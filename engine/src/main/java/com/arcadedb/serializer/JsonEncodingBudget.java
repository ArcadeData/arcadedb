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
package com.arcadedb.serializer;

import com.arcadedb.exception.HeapLimitExceededException;
import com.arcadedb.serializer.json.JSONArray;
import com.arcadedb.serializer.json.JSONObject;

import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import com.google.gson.JsonPrimitive;

import java.lang.invoke.MethodHandles;
import java.lang.invoke.VarHandle;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.nio.ByteOrder;
import java.util.Arrays;
import java.util.Map;
import java.util.function.LongConsumer;

/**
 * The size of the JSON the serializers build, taken while it is built: every value they write is counted when it is reached, and the
 * serialization stops as soon as whoever pays for the heap refuses the next charge.
 * <p>
 * What is counted is the heap the JSON tree takes, with the weights of {@code HeapEstimator.estimateJson}, plus the names of the
 * members. It is handed in batches of {@link #FORWARD_BYTES} to the {@code heap} the budget was built with, which throws when it
 * does not fit. With no heap to charge, the value of a column may not write more than {@link #MAX_TEXT_LENGTH} characters: the count
 * is an approximation, eight characters for a value plus the length of its text and of its name.
 * <p>
 * Counting a value is two additions and a comparison, and allocates nothing. {@code check} runs once for every batch: it is where
 * the caller stops a serialization that passed its deadline or was terminated.
 * <p>
 * One budget may serve all the rows of one answer, one after the other. Not thread-safe: it belongs to the thread that builds the
 * answer.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
public final class JsonEncodingBudget {
  /** The longest JSON of one value when there is no heap to charge it to. */
  public static final long MAX_TEXT_LENGTH = 100_000_000L;
  /** What is counted before it is charged and the caller's check runs. */
  static final        long FORWARD_BYTES   = 16 * 1024;

  private static final int SLOT_BYTES        = 8;
  private static final int OBJECT_BYTES      = 16;
  private static final int MEMBER_BYTES      = 48;
  private static final int TEXT_BYTES        = OBJECT_BYTES + 40;
  private static final int NUMBER_BYTES      = OBJECT_BYTES + 24;
  // a container, or a scalar written as a short text (a link, a date)
  private static final int VALUE_BYTES       = 80;
  private static final int VALUE_CHARS       = 8;
  // log10(2): the decimal digits of a number of so many bits
  private static final double DIGITS_PER_BIT = 0.30103;

  // What the six characters of an escape add to the one they stand for
  private static final int    UNICODE_EXTRA  = 5;
  // The characters each of the first ones takes beyond its own when it is written
  private static final byte[] ESCAPES        = new byte[128];

  // How a text of at least so many characters is looked at for the ones to escape, see writtenLength()
  private static final int       BLOCK_MIN_LENGTH = 64;
  private static final int       BLOCK_LENGTH     = 1024;
  private static final long      EACH_BYTE        = 0x0101010101010101L;
  private static final VarHandle EIGHT_BYTES      = MethodHandles.byteArrayViewVarHandle(long[].class, ByteOrder.nativeOrder());

  /** The texts of an answer are counted by their length alone until they are this long together: what their escapes may add is small then. */
  static final long UNSCANNED_CHARACTERS = 256 * 1024;

  static {
    Arrays.fill(ESCAPES, 0, 0x20, (byte) UNICODE_EXTRA);
    for (final char c : new char[] { '"', '\\', '\b', '\f', '\n', '\r', '\t' })
      ESCAPES[c] = 1;
  }

  private final LongConsumer heap;
  private final Runnable     check;
  // counted and not charged yet
  private       long         pending;
  // charged since the check ran last
  private       long         unchecked;
  // the characters of the column being written
  private       long         characters;
  // the characters of the texts counted by their length alone, in all the rows
  private       long         unscanned;
  // how many rows and documents are open around the value being written
  private       int          open;

  /**
   * @param heap  charged with the bytes the JSON takes, throws when they do not fit; {@code null} when nothing accounts them, and
   *              the fixed limit of {@link #MAX_TEXT_LENGTH} applies
   * @param check called now and then while a value is written, throws to stop it; {@code null} for none
   */
  public JsonEncodingBudget(final LongConsumer heap, final Runnable check) {
    this.heap = heap;
    this.check = check;
  }

  /** A new row or document: each of its columns has the whole fixed limit. Drops what a serialization that failed left behind. */
  void beginRow() {
    pending = 0L;
    characters = 0L;
    open = 0;
  }

  /**
   * A new value written on its own: it is the column. For a caller that walks a value itself and counts what it meets with
   * {@link #value(Object)} and {@link #text(long)}, until {@link #end()}.
   */
  public void beginValue() {
    beginRow();
    open = 1;
  }

  /** The row, document or value is complete: charges what was not charged yet. */
  public void end() {
    if (pending > 0)
      forward();
  }

  /** The members of a row or a document follow. */
  void openRecord() {
    ++open;
  }

  void closeRecord() {
    --open;
  }

  /** The name of a member whose value follows. */
  void member(final String name) {
    if (open == 1)
      characters = 0L;
    final long length = name != null ? countedLength(name) : 0L;
    count(MEMBER_BYTES + length, length);
  }

  /** A member of a map: never a column. */
  void entry(final String name) {
    final long length = name != null ? countedLength(name) : 0L;
    count(MEMBER_BYTES + length, length);
  }

  /** One value: a scalar whole, a container without what it holds. */
  public void value(final Object value) {
    switch (value) {
    case null -> count(SLOT_BYTES, VALUE_CHARS);
    case String text -> text(text);
    // a decimal is written with its digits, whose number the value alone bounds
    case BigDecimal decimal -> digits(decimal.unscaledValue());
    case BigInteger integer -> digits(integer);
    case Number number -> count(SLOT_BYTES + NUMBER_BYTES, VALUE_CHARS);
    case Boolean flag -> count(SLOT_BYTES + OBJECT_BYTES, VALUE_CHARS);
    default -> count(value == JSONObject.NULL ? SLOT_BYTES : SLOT_BYTES + VALUE_BYTES, VALUE_CHARS);
    }
  }

  /** A text, counted at the length it is written with. */
  public void text(final String text) {
    text(countedLength(text));
  }

  private long countedLength(final String text) {
    final int length = text.length();
    if (unscanned + length > UNSCANNED_CHARACTERS)
      return writtenLength(text);
    unscanned += length;
    return length;
  }

  /**
   * The characters {@code text} takes in a JSON document, without its quotes: a quote, a backslash and the control characters with a
   * short form take two, the other control characters and the two line separators of JavaScript take six.
   */
  public static long writtenLength(final String text) {
    return writtenLength(text, true);
  }

  /** {@link #writtenLength(String)} for a writer that may leave the two line separators of JavaScript as they are. */
  public static long writtenLength(final String text, final boolean lineSeparatorsEscaped) {
    final int length = text.length();
    // Neither separator is in a string of Latin-1 characters, which answers at once
    if (length < BLOCK_MIN_LENGTH || lineSeparatorsEscaped && (text.indexOf('\u2028') >= 0 || text.indexOf('\u2029') >= 0))
      return length + extraCharacters(text, 0, length, lineSeparatorsEscaped);

    // Few texts have a character to escape: the low bytes of the characters are tested eight at a time, and only a block where one of
    // them can be the byte of such a character is looked at character by character
    long written = length;
    final byte[] block = new byte[Math.min(length, BLOCK_LENGTH)];
    for (int begin = 0; begin < length; begin += BLOCK_LENGTH) {
      final int size = Math.min(BLOCK_LENGTH, length - begin);
      lowBytes(text, begin, size, block);
      int i = 0;
      for (; i + Long.BYTES <= size; i += Long.BYTES)
        if (mayHoldEscaped((long) EIGHT_BYTES.get(block, i)))
          written += extraCharacters(text, begin + i, begin + i + Long.BYTES, lineSeparatorsEscaped);
      written += extraCharacters(text, begin + i, begin + size, lineSeparatorsEscaped);
    }
    return written;
  }

  /** The one bulk copy of a string that allocates nothing and is a plain copy of its bytes when it is a Latin-1 one. */
  @SuppressWarnings("deprecation")
  private static void lowBytes(final String text, final int begin, final int size, final byte[] block) {
    text.getBytes(begin, begin + size, block, 0);
  }

  /** Whether one of the eight bytes is below a space, a quote or a backslash. May answer true for a block that has none, never false for one that has. */
  private static boolean mayHoldEscaped(final long bytes) {
    final long quotes = bytes ^ EACH_BYTE * '"';
    final long backslashes = bytes ^ EACH_BYTE * '\\';
    return ((bytes - EACH_BYTE * ' ' & ~bytes | quotes - EACH_BYTE & ~quotes | backslashes - EACH_BYTE & ~backslashes)
        & EACH_BYTE << 7) != 0L;
  }

  /** The characters the escapes add to the ones of {@code text} from {@code begin} to {@code end}. */
  private static long extraCharacters(final String text, final int begin, final int end, final boolean lineSeparatorsEscaped) {
    long extra = 0L;
    for (int i = begin; i < end; i++) {
      final char c = text.charAt(i);
      if (c < ESCAPES.length)
        extra += ESCAPES[c];
      else if (lineSeparatorsEscaped && (c == '\u2028' || c == '\u2029'))
        extra += UNICODE_EXTRA;
    }
    return extra;
  }

  /** A text of {@code length} characters. */
  public void text(final long length) {
    count(SLOT_BYTES + TEXT_BYTES + length, VALUE_CHARS + length);
  }

  /** A JSON document that is already built, about to be written as it is: its values and the names of its members. */
  public void json(final JSONObject json) {
    tree(json.getInternal());
  }

  /** A JSON array that is already built, see {@link #json(JSONObject)}. */
  public void json(final JSONArray json) {
    tree(json.getInternal());
  }

  private void tree(final JsonElement element) {
    if (element instanceof JsonObject object) {
      value(object);
      for (final Map.Entry<String, JsonElement> member : object.entrySet()) {
        entry(member.getKey());
        tree(member.getValue());
      }
    } else if (element instanceof JsonArray array) {
      value(array);
      for (int i = 0; i < array.size(); i++)
        tree(array.get(i));
    } else if (element instanceof JsonPrimitive primitive && !primitive.isBoolean())
      // a number too is written with all its digits
      text(primitive.getAsString());
    else
      value(null);
  }

  /** The elements of a primitive array, counted at once before they are written. */
  void numbers(final long elements) {
    count(elements * (SLOT_BYTES + NUMBER_BYTES), elements * VALUE_CHARS);
  }

  private void digits(final BigInteger value) {
    text((long) (value.bitLength() * DIGITS_PER_BIT));
  }

  private void count(final long bytes, final long chars) {
    pending += bytes;
    characters += chars;
    if (pending >= FORWARD_BYTES)
      forward();
  }

  private void forward() {
    final long bytes = pending;
    pending = 0L;

    if (heap != null)
      heap.accept(bytes);
    else if (characters > MAX_TEXT_LENGTH)
      throw new HeapLimitExceededException("The JSON of a value would be longer than " + MAX_TEXT_LENGTH
          + " characters; return a part of the value, or fewer nested elements");

    unchecked += bytes;
    if (unchecked >= FORWARD_BYTES) {
      unchecked = 0L;
      if (check != null)
        check.run();
    }
  }
}
