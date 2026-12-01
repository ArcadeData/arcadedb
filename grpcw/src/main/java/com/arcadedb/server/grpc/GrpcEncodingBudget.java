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
package com.arcadedb.server.grpc;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Document;
import com.arcadedb.query.sql.executor.Result;
import com.google.gson.JsonArray;
import com.google.gson.JsonElement;
import com.google.gson.JsonObject;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

import java.util.Iterator;
import java.util.Map;

/**
 * The size one outgoing message may reach while its values are being encoded, counted in approximate wire bytes. The value
 * encoders copy every element they reach, so what they build is measured as the client reads it. Every value is charged
 * {@link #VALUE_COST} and every text or byte string its length, and the encoding stops with {@code RESOURCE_EXHAUSTED} once the
 * total passes the ceiling, which is {@link GlobalConfiguration#GRPC_MAX_MESSAGE_SIZE}: a message larger than that is not one
 * the server's own limit accepts. The count is an approximation: a text is charged by its number of characters, not of UTF-8
 * bytes, which is cheaper to take and within a small factor of it.
 * <p>
 * One budget covers one outgoing message (a unary response, a streamed batch, a materialized result), created where the message
 * starts and handed down the recursion. It is single-threaded and keeps no state besides its counter, so charging a value is a
 * subtraction and a comparison.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GrpcEncodingBudget {
  /** Approximate wire bytes of one value: its tag, its length prefix and a small payload. */
  static final int VALUE_COST = 8;

  /**
   * How many messages a protobuf decoder lets one open inside another: {@code CodedInputStream} refuses a message nested deeper with
   * "Protocol message had too many levels of nesting", and the gRPC marshaller of every client (Java, Go, Python) reads with that
   * limit. A value encoded deeper is a response nobody can read, which the client reports as a failure to read the message
   * ({@code CANCELLED: Failed to read message}) with nothing about the value that caused it.
   */
  static final int MAX_MESSAGE_DEPTH = 100;
  /** The levels of messages a property value sits inside: ExecuteQueryResponse, QueryResult, GrpcRecord and the entry of the property. */
  private static final int ROOT_DEPTH = 4;
  /** A list adds a GrpcList and the GrpcValue of its element to the depth of what it holds. */
  private static final int LIST_DEPTH = 2;
  /** A map, an embedded document or a row adds a GrpcMap (or GrpcEmbedded), its entry and the GrpcValue of its value. */
  private static final int MAP_DEPTH  = 3;

  private static final long MEGABYTE = 1024L * 1024L;

  private final long limitBytes;
  private       long remaining;
  private       int  depth;

  GrpcEncodingBudget(final long limitBytes) {
    this.limitBytes = limitBytes;
    this.remaining = limitBytes;
  }

  /** A budget of {@code megabytes} MB, never less than the 1 MB the setting itself is bounded by. */
  static GrpcEncodingBudget ofMegabytes(final int megabytes) {
    return new GrpcEncodingBudget(Math.max(1, megabytes) * MEGABYTE);
  }

  /** A budget sized by the server's configuration of {@link GlobalConfiguration#GRPC_MAX_MESSAGE_SIZE}. */
  static GrpcEncodingBudget of(final ContextConfiguration configuration) {
    return ofMegabytes(configuration.getValueAsInteger(GlobalConfiguration.GRPC_MAX_MESSAGE_SIZE));
  }

  /** A budget for an encoder that has no server configuration in reach: the default of the setting. */
  static GrpcEncodingBudget ofDefault() {
    return ofMegabytes(((Number) GlobalConfiguration.GRPC_MAX_MESSAGE_SIZE.getDefValue()).intValue());
  }

  /** Charges one value. */
  void chargeValue() {
    charge(VALUE_COST);
  }

  /** Charges {@code bytes} more, and fails the encoding once the ceiling is passed. Stays failed for every later charge. */
  void charge(final long bytes) {
    remaining -= bytes;
    if (remaining < 0)
      throw exceeded();
  }

  /** Charges the text or the bytes a scalar carries; a scalar of any other kind is covered by {@link #chargeValue()}. */
  GrpcValue chargeScalar(final GrpcValue encoded) {
    switch (encoded.getKindCase()) {
    case STRING_VALUE -> charge(encoded.getStringValue().length());
    case BYTES_VALUE -> charge(encoded.getBytesValue().size());
    default -> {
    }
    }
    return encoded;
  }

  /**
   * Opens {@code value} for encoding: refuses it when the message it becomes would sit deeper than {@link #MAX_MESSAGE_DEPTH}, and counts
   * the levels that what it holds will sit deeper. Called before the encoding of every value, and paired with {@link #ascend} in a
   * {@code finally} once the value is encoded.
   */
  void descend(final Object value) {
    enter(levelsOf(value), carriesMessage(value));
  }

  void ascend(final Object value) {
    depth -= levelsOf(value);
  }

  /** As {@link #descend(Object)} for a Gson element, which the JSON encoder walks itself. */
  void descendJson(final JsonElement json) {
    enter(levelsOfJson(json), json != null && !json.isJsonPrimitive() && !json.isJsonNull());
  }

  void ascendJson(final JsonElement json) {
    depth -= levelsOfJson(json);
  }

  private void enter(final int levels, final boolean carriesMessage) {
    // the GrpcValue of this value sits at ROOT_DEPTH + depth, and the message it carries (a map, a timestamp, a decimal) one deeper
    if (ROOT_DEPTH + depth + (carriesMessage ? 1 : 0) > MAX_MESSAGE_DEPTH)
      throw tooDeep();
    depth += levels;
  }

  /** The levels of messages what a value holds sits deeper than the value: 0 for a scalar. */
  private static int levelsOf(final Object value) {
    // a Gson element is counted by descendJson, as the JSON encoder reaches each of its members
    if (value instanceof JsonElement)
      return 0;
    if (value instanceof Map || value instanceof Document || value instanceof Result)
      return MAP_DEPTH;
    if (value instanceof Iterable || value instanceof Iterator || (value != null && value.getClass().isArray() && !(value instanceof byte[])))
      return LIST_DEPTH;
    return 0;
  }

  private static int levelsOfJson(final JsonElement json) {
    return json instanceof JsonObject ? MAP_DEPTH : json instanceof JsonArray ? LIST_DEPTH : 0;
  }

  /** Whether the GrpcValue of {@code value} holds a message of its own, which sits one level deeper: false for a text, a number, a boolean, bytes. */
  private static boolean carriesMessage(final Object value) {
    return !(value == null || value instanceof Boolean || value instanceof CharSequence || value instanceof Character || value instanceof Enum
        || value instanceof java.util.UUID || value instanceof byte[] || value instanceof Number && !(value instanceof java.math.BigDecimal));
  }

  private static StatusRuntimeException tooDeep() {
    return Status.RESOURCE_EXHAUSTED.withDescription("A value is nested too deeply to encode: a gRPC message carries at most " + MAX_MESSAGE_DEPTH
        + " levels of nested messages (about " + (MAX_MESSAGE_DEPTH - ROOT_DEPTH) / MAP_DEPTH
        + " levels of maps, embedded documents or rows) and no client could read it; select a part of the value, or read it over HTTP").asRuntimeException();
  }

  private StatusRuntimeException exceeded() {
    return Status.RESOURCE_EXHAUSTED.withDescription("The result is too large to encode: it exceeds " + limitBytes / MEGABYTE + " MB ("
        + GlobalConfiguration.GRPC_MAX_MESSAGE_SIZE.getKey() + "); select fewer or smaller values").asRuntimeException();
  }
}
