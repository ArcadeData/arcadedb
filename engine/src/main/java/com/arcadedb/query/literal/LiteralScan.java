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
package com.arcadedb.query.literal;

import java.util.Arrays;
import java.util.concurrent.ThreadLocalRandom;

/**
 * The literal tokens a lexer found in one query text, and the text's SHAPE: the text with every one of those tokens replaced
 * by a marker naming its token type. Two texts with the same shape differ only in the values of their literals, so the parser
 * builds the same tree for both - its decisions read token types, never token text - and a decision taken on that tree about
 * which literal can become a parameter holds for every text of the shape (issue #8307).
 * <p>
 * Positions are character offsets into the text. A literal immediately preceded by a minus token records where that minus
 * starts, because the grammar may fold the sign into the literal and the policy then extracts both together.
 * <p>
 * The shape also records which literals are written identically (same token type, same text): both languages match an
 * expression against another by its text (an ORDER BY or GROUP BY item against a projection), so two identical literals must
 * be either both extracted, as one parameter, or both kept. Recording it in the shape makes that a property of the shape, so
 * one decision still holds for every text of the shape.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
public final class LiteralScan {
  /** Separates a literal marker from the text around it; a text holding this character is never parameterized. */
  public static final char MARKER = '\u0000';

  /** Up to this many literals the first identical one is found by a linear search, which allocates nothing. */
  private static final int LINEAR_SEARCH_LIMIT = 16;

  /**
   * The multiplier of the hash of a literal, chosen when the JVM starts. The literals are written by whoever sends the statement,
   * and with a multiplier everybody knows (the 31 of {@link String#hashCode()}) thousands of them could be written to fall in one
   * place of the table, which then costs a comparison with every one before it for each of them.
   */
  private static final int HASH_MULTIPLIER = ThreadLocalRandom.current().nextInt() | 1;

  private final String text;
  private       String shape;
  private       int    count;
  private       int[]  starts      = new int[4];
  private       int[]  ends        = new int[4];
  private       int[]  minusStarts = new int[4];
  private       int[]  tokenTypes  = new int[4];
  private       int[]  duplicateOf = new int[4];
  // first literal of each distinct (token type, text), as an index plus one in an open-addressing table (0 is an empty slot), built
  // once a text holds more literals than a linear search is worth. It holds indexes, not keys: a literal is compared with the ones
  // already in it in place, so a long list of literals allocates nothing per literal (issue #13239)
  private       int[]  firstByText;
  private       int    firstsInTable;
  // the language's own lexing of the text, for the parse of the same text to read instead of lexing it again (issue #13239)
  private       Object lexed;
  // the text is known to hold more literals than a shape records, without having recorded them
  private       boolean bulk;

  public LiteralScan(final String text) {
    this.text = text;
  }

  /**
   * Records a literal token. Tokens are recorded in the order they appear in the text.
   *
   * @param tokenType  the lexer token type, part of the shape
   * @param start      offset of the first character of the token
   * @param end        offset after the last character of the token
   * @param minusStart offset of a minus token that immediately precedes the literal, or -1
   */
  public void add(final int tokenType, final int start, final int end, final int minusStart) {
    if (count > LiteralParameterizer.MAX_LITERALS)
      // one literal over the limit says the text is bulk (see isBulk): the rest of them are never read, so none is recorded and
      // none is compared with the ones before it (issue #13239)
      return;
    if (count == starts.length) {
      final int capacity = count * 2;
      starts = Arrays.copyOf(starts, capacity);
      ends = Arrays.copyOf(ends, capacity);
      minusStarts = Arrays.copyOf(minusStarts, capacity);
      tokenTypes = Arrays.copyOf(tokenTypes, capacity);
      duplicateOf = Arrays.copyOf(duplicateOf, capacity);
    }
    starts[count] = start;
    ends[count] = end;
    minusStarts[count] = minusStart;
    tokenTypes[count] = tokenType;
    duplicateOf[count] = findFirstIdentical(tokenType, start, end);
    ++count;
  }

  private int findFirstIdentical(final int tokenType, final int start, final int end) {
    if (firstByText == null && count < LINEAR_SEARCH_LIMIT) {
      for (int j = 0; j < count; j++)
        if (duplicateOf[j] < 0 && tokenTypes[j] == tokenType && ends[j] - starts[j] == end - start
            && text.regionMatches(starts[j], text, start, end - start))
          return j;
      return -1;
    }
    if (firstByText == null) {
      firstByText = new int[Integer.highestOneBit(count * 2) << 1];
      for (int j = 0; j < count; j++)
        if (duplicateOf[j] < 0) {
          insert(j);
          ++firstsInTable;
        }
    }

    final int mask = firstByText.length - 1;
    int slot = hash(tokenType, start, end) & mask;
    for (int entry = firstByText[slot]; entry != 0; entry = firstByText[slot]) {
      final int j = entry - 1;
      if (tokenTypes[j] == tokenType && ends[j] - starts[j] == end - start && text.regionMatches(starts[j], text, start, end - start))
        return j;
      slot = (slot + 1) & mask;
    }

    // the first of its text: the literal being added, which is not counted yet
    if (++firstsInTable * 2 > firstByText.length) {
      grow();
      insert(count);
    } else
      firstByText[slot] = count + 1;
    return -1;
  }

  /** Puts the literal at {@code index}, known to be the first of its text, in the table. */
  private void insert(final int index) {
    final int mask = firstByText.length - 1;
    int slot = hash(tokenTypes[index], starts[index], ends[index]) & mask;
    while (firstByText[slot] != 0)
      slot = (slot + 1) & mask;
    firstByText[slot] = index + 1;
  }

  /** Doubles the table, keeping the literals in it. The literal being added is not in it, and not counted yet. */
  private void grow() {
    final int[] old = firstByText;
    firstByText = new int[old.length << 1];
    for (final int entry : old)
      if (entry != 0)
        insert(entry - 1);
  }

  private int hash(final int tokenType, final int start, final int end) {
    int hash = tokenType;
    for (int i = start; i < end; i++)
      hash = HASH_MULTIPLIER * hash + text.charAt(i);
    // the finalizer of MurmurHash3: the table is indexed by the low bits
    hash ^= hash >>> 16;
    hash *= 0x85ebca6b;
    hash ^= hash >>> 13;
    hash *= 0xc2b2ae35;
    return hash ^ (hash >>> 16);
  }

  /**
   * The scan of a text already known to hold more literals than {@link LiteralParameterizer#MAX_LITERALS}: it records none, as
   * nothing is ever made of the literals of such a text, and carries the language's own lexing of it so the parse that follows
   * does not lex it again (issue #13239).
   *
   * @param text  the text that was lexed
   * @param lexed whatever the language's parser reads in place of lexing {@code text}: opaque here, returned by {@link #getLexed}
   */
  public static LiteralScan bulk(final String text, final Object lexed) {
    final LiteralScan scan = new LiteralScan(text);
    scan.bulk = true;
    scan.keepLexed(lexed);
    return scan;
  }

  /**
   * Keeps the language's own lexing of the text, so the parse of the text reads it in place of lexing the text again (issue #13239).
   *
   * @param lexed whatever the language's parser reads in place of lexing the text: opaque here, returned by {@link #getLexed}
   */
  public void keepLexed(final Object lexed) {
    this.lexed = lexed;
  }

  /**
   * Whether the text holds more literals than a shape records ({@link LiteralParameterizer#MAX_LITERALS}): such a text is keyed as
   * written and never cached. A scan that read the literals one by one stops recording at the first one over the limit, so its
   * {@link #size()} then says "more than the limit" and no more than that.
   */
  public boolean isBulk() {
    return bulk || count > LiteralParameterizer.MAX_LITERALS;
  }

  /** What the language's lexer produced for the text, or null when the scan kept nothing (see {@link #keepLexed}). */
  public Object getLexed() {
    return lexed;
  }

  public String getText() {
    return text;
  }

  public int size() {
    return count;
  }

  public int getStart(final int index) {
    return starts[index];
  }

  public int getEnd(final int index) {
    return ends[index];
  }

  public int getMinusStart(final int index) {
    return minusStarts[index];
  }

  public int getTokenType(final int index) {
    return tokenTypes[index];
  }

  /** The first literal written identically to this one, or -1 when this one is the first of its text. */
  public int getDuplicateOf(final int index) {
    return duplicateOf[index];
  }

  /** The index of the literal starting at {@code offset}, or -1 when no literal starts there. */
  public int indexOfStart(final int offset) {
    final int found = Arrays.binarySearch(starts, 0, count, offset);
    return found < 0 ? -1 : found;
  }

  /**
   * The text with every literal replaced by {@link #MARKER}, its token type and the position (plus one) of the first literal
   * written identically, or 0. Computed once. Both are written as one 16-bit character: token types are a few hundred, and a
   * text with more than {@code LiteralParameterizer.MAX_LITERALS} (4096) literals is never scanned into a shape.
   */
  public String getShape() {
    if (shape == null) {
      final StringBuilder builder = new StringBuilder(text.length());
      int last = 0;
      for (int i = 0; i < count; i++) {
        builder.append(text, last, starts[i]).append(MARKER).append((char) tokenTypes[i]).append((char) (duplicateOf[i] + 1));
        last = ends[i];
      }
      shape = builder.append(text, last, text.length()).toString();
    }
    return shape;
  }

  /**
   * True when {@code text} can be scanned: it holds no {@link #MARKER}, which would make two shapes ambiguous, and no name in
   * the generated parameter namespace, which the extracted parameters would collide with.
   */
  public static boolean isEligible(final String text) {
    if (text.indexOf(MARKER) >= 0)
      return false;
    final String prefix = LiteralParameterizer.PARAMETER_PREFIX;
    for (int i = text.indexOf('_'); i >= 0 && i <= text.length() - prefix.length(); i = text.indexOf('_', i + 1))
      if (text.regionMatches(true, i, prefix, 0, prefix.length()))
        return false;
    return true;
  }
}
