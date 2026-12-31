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
import io.grpc.Status;
import io.grpc.StatusRuntimeException;

/**
 * The size one outgoing message may reach while its values are being encoded, counted in approximate wire bytes. The value
 * encoders copy every element they reach, so what they build is measured as the client reads it. Every value is charged
 * {@link #VALUE_COST} and every text or byte string its length, and the encoding stops with {@code RESOURCE_EXHAUSTED} once the
 * total passes the ceiling, which is {@link GlobalConfiguration#GRPC_MAX_MESSAGE_SIZE}: a message larger than that is not one
 * the server's own limit accepts. The count is an approximation: a text is charged by its number of characters, not of UTF-8
 * bytes, which is cheaper to take and within a small factor of it.
 * <p>
 * One budget covers one outgoing message (a unary response, a streamed batch, a materialized result), created where the message
 * starts and handed down the recursion. Besides its counter it keeps how deep the value being encoded sits in that message, so
 * that a value nested deeper than a client reads is refused as well (issue #14141). Charging a value is a subtraction and a
 * comparison, opening a container an addition and a comparison.
 * <p>
 * A budget belongs to one message and to the one thread that encodes it: the counter and the depth are plain fields, and the depth
 * is only right while every {@link #descend} is undone by its {@link #ascend}. Never share one between messages or threads.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
final class GrpcEncodingBudget {
  /** Approximate wire bytes of one value: its tag, its length prefix and a small payload. */
  static final int VALUE_COST = 8;

  /**
   * How many messages a protobuf decoder lets one open inside another: {@code CodedInputStream} refuses a message nested deeper with
   * "Protocol message had too many levels of nesting", and the gRPC marshaller of the Java client reads with that limit, as the
   * Python and C++ ones do. It is the lowest default among the protobuf runtimes (Go reads deeper), so it is the one a response
   * has to fit. A value encoded deeper is a response those clients cannot read, which they report as a failure to read the
   * message ({@code CANCELLED: Failed to read message}) with nothing about the value that caused it (issue #14141).
   */
  static final int MAX_MESSAGE_DEPTH          = 100;
  /**
   * How deep the value of a record's property sits in an {@code ExecuteQueryResponse}: QueryResult, GrpcRecord, the entry of the
   * property, its GrpcValue. The deepest any response places the value of a record (a search hit sits as deep), so it is where a
   * budget starts.
   */
  static final int EXECUTE_QUERY_VALUE_DEPTH  = 4;
  /**
   * How deep the value of a facet bucket sits in the response or the batch that carries the facets: GrpcFacets, the entry of the
   * facet, GrpcFacetResult, GrpcFacetBucket, its GrpcValue. One deeper than the value of a row, so a facet value counted from
   * {@link #EXECUTE_QUERY_VALUE_DEPTH} went out one level past what a client reads. The values a GrpcFacetResult holds itself
   * (min, max, sum, avg, after) sit one level less deep and are counted from here too: refused one level early, never unreadable.
   */
  static final int FACET_VALUE_DEPTH          = 5;
  /**
   * How deep the value of a record's property sits in a response that holds its records itself (the QueryResult of StreamQuery,
   * ExecuteCommandResponse, LookupByRidResponse): GrpcRecord, the entry of the property, its GrpcValue.
   */
  static final int RECORD_VALUE_DEPTH         = 3;
  /** What a list holds sits two messages deeper than the list: the GrpcList and the GrpcValue of the element. */
  static final int LIST_LEVELS                = 2;
  /** What a map holds sits three messages deeper than the map: the GrpcMap (or GrpcEmbedded), its entry and the GrpcValue. */
  static final int MAP_LEVELS                 = 3;

  private static final long MEGABYTE = 1024L * 1024L;

  private final long limitBytes;
  private       long remaining;
  /** How deep the GrpcValue being encoded sits in the outgoing message, the message itself being level 0. */
  private       int  depth = EXECUTE_QUERY_VALUE_DEPTH;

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

  /**
   * Tells the budget how deep the values it is handed first sit in the message they go out in, when that is not
   * {@link #EXECUTE_QUERY_VALUE_DEPTH}. Answers this budget.
   */
  GrpcEncodingBudget valuesAt(final int valueDepth) {
    depth = valueDepth;
    return this;
  }

  /**
   * Charges one value, and refuses it when its GrpcValue would sit deeper than a client reads. Both encoders call it once for every
   * value they encode, so this is where every value meets the depth limit.
   */
  void chargeValue() {
    if (depth > MAX_MESSAGE_DEPTH)
      throw tooDeep();
    charge(VALUE_COST);
  }

  /** Charges {@code bytes} more, and fails the encoding once the ceiling is passed. Stays failed for every later charge. */
  void charge(final long bytes) {
    remaining -= bytes;
    if (remaining < 0)
      throw exceeded();
  }

  /**
   * Whether a charge passed the ceiling: the message is full. A value refused for its depth leaves this false, which is how the
   * two refusals, both {@code RESOURCE_EXHAUSTED}, are told apart by a caller that can start a new message for the size only.
   */
  boolean exhausted() {
    return remaining < 0;
  }

  /**
   * Charges the text or the bytes a scalar carries; a scalar of any other kind is covered by {@link #chargeValue()}. A scalar that
   * is a message of its own (a timestamp, a decimal, a link) is refused when that message would sit deeper than a client reads.
   */
  GrpcValue chargeScalar(final GrpcValue encoded) {
    switch (encoded.getKindCase()) {
    case STRING_VALUE -> charge(encoded.getStringValue().length());
    case BYTES_VALUE -> charge(encoded.getBytesValue().size());
    case TIMESTAMP_VALUE, LINK_VALUE, DECIMAL_VALUE, FLOAT_ARRAY_VALUE, DOUBLE_ARRAY_VALUE -> openMessage();
    default -> {
    }
    }
    return encoded;
  }

  /**
   * The depth check of a value an encoder builds by hand instead of through its {@code toGrpcValue} (the link a record is sent as,
   * the {@code @rid} and {@code @type} of a record sent as a map, a packed array): refuses it when it, or the message it carries,
   * would sit deeper than a client reads. Charges nothing.
   */
  GrpcValue placed(final GrpcValue value) {
    final int messages = switch (value.getKindCase()) {
      case TIMESTAMP_VALUE, LINK_VALUE, DECIMAL_VALUE, FLOAT_ARRAY_VALUE, DOUBLE_ARRAY_VALUE, LIST_VALUE, MAP_VALUE, EMBEDDED_VALUE -> 1;
      default -> 0;
    };
    if (depth + messages > MAX_MESSAGE_DEPTH)
      throw tooDeep();
    return value;
  }

  /** Refuses the message the value being encoded carries (one level below its GrpcValue) when a client could not read it. */
  private void openMessage() {
    if (depth >= MAX_MESSAGE_DEPTH)
      throw tooDeep();
  }

  /**
   * Opens the container the value being encoded is, in the encoder arm that writes it: {@code levels} is how many messages deeper
   * than the container its elements sit, {@link #LIST_LEVELS} or {@link #MAP_LEVELS}. Refuses the container itself when its message
   * would sit deeper than a client reads; each element is then refused or not at its own depth, by {@link #chargeValue()}, so an
   * empty container at the last level is still sent. Paired with {@link #ascend} in a {@code finally}: the count follows what the
   * encoder writes rather than the Java class of the value, so a row that is sent as its record, a record sent as a link and a
   * path sent as a map are each counted once, as written.
   */
  void descend(final int levels) {
    openMessage();
    depth += levels;
  }

  void ascend(final int levels) {
    depth -= levels;
  }

  private static StatusRuntimeException tooDeep() {
    return Status.RESOURCE_EXHAUSTED.withDescription("A value is nested too deeply to encode: a gRPC message carries at most " + MAX_MESSAGE_DEPTH
        + " levels of nested messages (about " + (MAX_MESSAGE_DEPTH - EXECUTE_QUERY_VALUE_DEPTH) / MAP_LEVELS
        + " levels of maps, embedded documents or rows) and a client could not read it; select a part of the value, or read it over HTTP").asRuntimeException();
  }

  private StatusRuntimeException exceeded() {
    return Status.RESOURCE_EXHAUSTED.withDescription("The result is too large to encode: it exceeds " + limitBytes / MEGABYTE + " MB ("
        + GlobalConfiguration.GRPC_MAX_MESSAGE_SIZE.getKey() + "); select fewer or smaller values").asRuntimeException();
  }
}
