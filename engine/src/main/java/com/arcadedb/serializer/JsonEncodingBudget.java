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

import java.math.BigDecimal;
import java.math.BigInteger;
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

  private final LongConsumer heap;
  private final Runnable     check;
  // counted and not charged yet
  private       long         pending;
  // charged since the check ran last
  private       long         unchecked;
  // the characters of the column being written
  private       long         characters;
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
    final int length = name != null ? name.length() : 0;
    count(MEMBER_BYTES + length, length);
  }

  /** A member of a map: never a column. */
  void entry(final String name) {
    final int length = name != null ? name.length() : 0;
    count(MEMBER_BYTES + length, length);
  }

  /** One value: a scalar whole, a container without what it holds. */
  public void value(final Object value) {
    switch (value) {
    case null -> count(SLOT_BYTES, VALUE_CHARS);
    case String text -> text(text.length());
    // a decimal is written with its digits, whose number the value alone bounds
    case BigDecimal decimal -> digits(decimal.unscaledValue());
    case BigInteger integer -> digits(integer);
    case Number number -> count(SLOT_BYTES + NUMBER_BYTES, VALUE_CHARS);
    case Boolean flag -> count(SLOT_BYTES + OBJECT_BYTES, VALUE_CHARS);
    default -> count(value == JSONObject.NULL ? SLOT_BYTES : SLOT_BYTES + VALUE_BYTES, VALUE_CHARS);
    }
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
      text(primitive.getAsString().length());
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
