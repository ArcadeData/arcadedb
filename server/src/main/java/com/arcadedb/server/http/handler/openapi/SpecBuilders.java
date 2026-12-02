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
package com.arcadedb.server.http.handler.openapi;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.http.HttpSessionManager;
import com.arcadedb.server.http.handler.DatabaseAbstractHandler;

import io.swagger.v3.oas.models.Operation;
import io.swagger.v3.oas.models.headers.Header;
import io.swagger.v3.oas.models.media.Content;
import io.swagger.v3.oas.models.media.MediaType;
import io.swagger.v3.oas.models.media.Schema;
import io.swagger.v3.oas.models.parameters.Parameter;
import io.swagger.v3.oas.models.parameters.RequestBody;
import io.swagger.v3.oas.models.responses.ApiResponse;
import io.swagger.v3.oas.models.responses.ApiResponses;
import io.swagger.v3.oas.models.security.SecurityRequirement;

import java.util.List;

/**
 * Shared builders for the OpenAPI contributors. Carries no domain knowledge: every method turns a
 * few literals into one swagger model object, so a contributor reads as a declaration of its
 * endpoints rather than as model plumbing.
 */
public final class SpecBuilders {
  public static final String JSON      = "application/json";
  public static final String ERROR_REF = "ErrorResponse";

  /**
   * The 504 of a route that an HA follower forwards to the leader instead of executing locally (issue #7507).
   * Shared so the two specs that document such a route cannot drift apart on what it means.
   */
  public static final String LEADER_FORWARD_TIMEOUT_DESCRIPTION =
      "On an HA follower, the command is forwarded to the leader and the leader did not answer within '"
          + GlobalConfiguration.HA_PROXY_READ_TIMEOUT.getKey() + "' (or '"
          + GlobalConfiguration.HA_PROXY_LONG_COMMAND_TIMEOUT.getKey() + "' for a restore or an import). It may "
          + "still be running on the leader: check there before retrying";

  /**
   * The session header, and the four paragraphs every session-aware operation says about it.
   * <p>
   * Written once here for the reason {@link #LEADER_FORWARD_TIMEOUT_DESCRIPTION} is: issue #7402 documented
   * three {@code /api/v1/ts} operations and issue #7681 added ten more across two further contributors, and
   * three copies of the same paragraph is three chances to answer the question differently.
   */
  public static final String SESSION_HEADER = HttpSessionManager.ARCADEDB_SESSION_ID;

  public static final String SESSION_REQUEST_DESCRIPTION = """
      Session id returned by 'beginTransaction'. Present it to run this call inside that transaction: the \
      call then runs under the session's lock and principal and refreshes its idle timer. Omit it to run \
      outside any transaction.""";

  /**
   * What the session header means on a time-series WRITE, which is not the same thing it means on a read and
   * is the whole of issue #7657/#7658. A read really does run inside the named transaction; an append does not
   * join it, and never has - {@code TimeSeriesShard.appendSamples} commits its own transaction whatever the
   * caller has open (#7410). Describing the two the same way is how a generated client ends up with a write
   * method whose contract is atomicity the server does not offer. Pinned by
   * {@code Issue7657TimeSeriesWriteSpecStatesNonAtomicityTest}.
   */
  public static final String WRITE_SESSION_REQUEST_DESCRIPTION = """
      Session id returned by 'beginTransaction'. It makes this call run under that session's lock and \
      principal and refreshes its idle timer, so a client that only ingests does not have its transaction \
      reaped underneath it, and it turns a session id this server no longer knows into a 404 rather than a \
      silent write outside the transaction you believe you are in.

      It does NOT put the samples in that transaction. They are committed as they are appended and are \
      readable by everyone before you commit anything; rolling the transaction back does not remove them. \
      Omit it to run outside any transaction: for the samples themselves that is the same thing.""";

  public static final String SESSION_RESPONSE_DESCRIPTION =
      "Echo of the session id this call ran inside. Absent when the call ran outside a transaction.";

  /**
   * The one session refusal every operation of {@code DatabaseAbstractHandler} shares, the ones that degrade an id they cannot
   * resolve included (issue #12810): the id resolves, but to a transaction of another database. Appended to the 404 of the
   * operations whose text otherwise says a session id is never the reason for one.
   */
  public static final String SESSION_OF_ANOTHER_DATABASE_DESCRIPTION =
      " A session id of a transaction begun on another database also answers 404: the call does not run, and that "
          + "transaction is left as it was.";

  /**
   * What a 404 covers on a session-aware READ. A read overrides {@code requiresTransaction()} to false and so
   * reaches {@code DatabaseAbstractHandler}'s degrading branch, exactly as {@code GET /query} does.
   */
  public static final String READ_STALE_SESSION_DESCRIPTION =
      "Database not found. A session id that no longer resolves is NOT an error here: the read degrades to "
          + "running outside the transaction and still answers 200, reporting the degrade in the "
          + DatabaseAbstractHandler.SESSION_EXPIRED + " response header." + SESSION_OF_ANOTHER_DATABASE_DESCRIPTION;

  /**
   * The header {@code DatabaseAbstractHandler} sets on an operation that RAN a request naming a session it could
   * not resolve, instead of refusing it (issue #7714).
   * <p>
   * Lives here for the same reason the four paragraphs above do: the header is set by the base handler, so every
   * operation whose {@code rejectsUnresolvableSession()} is false carries it - the three {@code /api/v1/ts}
   * routes, the ten Grafana and Prometheus ones #7681 bound to the session, {@code GET /api/v1/query}, and the
   * three transaction endpoints. A client generated from this contract can otherwise not tell an answer produced
   * inside the transaction it named from one produced outside it, which is the whole point of #7714.
   */
  public static final String SESSION_EXPIRED_HEADER = DatabaseAbstractHandler.SESSION_EXPIRED;

  public static final String SESSION_EXPIRED_DESCRIPTION =
      "Present only when the request named a session id this server could not resolve (committed, rolled back, "
          + "expired, or owned by another principal). It carries that id reduced to the characters a session id "
          + "is made of - anything else becomes '?', and an overlong one is truncated - and says this answer "
          + "was produced "
          + "OUTSIDE the transaction the caller named rather than inside it. The call is not refused, which is "
          + "what keeps a read-after-commit and an idempotent retry working; the gRPC TimeSeriesQuery and "
          + "TimeSeriesLatest RPCs refuse the same case with FAILED_PRECONDITION, following their own "
          + "protocol's convention.";

  /**
   * What a 404 covers on a session-aware WRITE, which answers true to {@code rejectsUnresolvableSession()}.
   * The quoted text is the message {@code AbstractServerHttpHandler} actually sends.
   */
  public static final String WRITE_STALE_SESSION_DESCRIPTION =
      "Database not found, or the session id header names a transaction that no longer resolves "
          + "(\"Remote transaction session not found or expired\"): a write is refused rather than run outside "
          + "the transaction the caller believes it is inside.";

  private SpecBuilders() {
  }

  /** The optional {@code arcadedb-session-id} request header, on an operation that honours it. */
  public static Parameter sessionHeaderParam() {
    return headerParam(SESSION_HEADER, SESSION_REQUEST_DESCRIPTION, false);
  }

  /** The optional {@code arcadedb-session-id} request header, on a write that does NOT join the transaction. */
  public static Parameter writeSessionHeaderParam() {
    return headerParam(SESSION_HEADER, WRITE_SESSION_REQUEST_DESCRIPTION, false);
  }

  /**
   * The optional {@code X-ArcadeDB-Query-Tag} request header (issue #9680): the label under which the statement is listed
   * by {@code list queries} and terminated by {@code terminate queries tag}.
   */
  public static Parameter queryTagHeaderParam() {
    return headerParam("X-ArcadeDB-Query-Tag", """
        Opaque label of at most 256 printable characters for the work this request runs. The statement is listed \
        under it by the 'list queries' server command and can be stopped with 'terminate queries tag <label>'. Sent \
        to /begin, it labels every statement of the transaction session that carries no label of its own""", false);
  }

  /** The {@code arcadedb-session-id} echo a session-aware operation puts on its success response. */
  public static Header sessionEchoHeader() {
    return stringHeader(SESSION_RESPONSE_DESCRIPTION);
  }

  /**
   * The {@code arcadedb-session-expired} header a DEGRADING operation puts on its success response - one that
   * runs a request naming an unresolvable session rather than refusing it (issue #7714).
   */
  public static Header sessionExpiredHeader() {
    return stringHeader(SESSION_EXPIRED_DESCRIPTION);
  }

  public static Parameter pathParam(final String name, final String description) {
    return pathParam(name, description, null);
  }

  public static Parameter pathParam(final String name, final String description, final List<String> enumValues) {
    final Parameter param = new Parameter();
    param.setName(name);
    param.setIn("path");
    param.setRequired(true);
    param.setDescription(description);
    final Schema<String> schema = new Schema<>();
    schema.setType("string");
    if (enumValues != null)
      schema.setEnum(enumValues);
    param.setSchema(schema);
    return param;
  }

  public static Parameter queryParam(final String name, final String description, final boolean required) {
    return queryParam(name, description, required, "string");
  }

  public static Parameter queryParam(final String name, final String description, final boolean required,
      final String type) {
    final Parameter param = new Parameter();
    param.setName(name);
    param.setIn("query");
    param.setRequired(required);
    param.setDescription(description);
    param.setSchema(new Schema<>().type(type));
    return param;
  }

  public static Parameter headerParam(final String name, final String description, final boolean required) {
    final Parameter param = new Parameter();
    param.setName(name);
    param.setIn("header");
    param.setRequired(required);
    param.setDescription(description);
    param.setSchema(new Schema<>().type("string"));
    return param;
  }

  public static Header stringHeader(final String description) {
    final Header header = new Header();
    header.setDescription(description);
    header.setSchema(new Schema<>().type("string"));
    return header;
  }

  /**
   * A query parameter the server reads as a repeated multi-valued key. Declared as an array with
   * form style and explode enabled, which serializes as name=v1&name=v2, the form a repeated
   * parameter actually takes on the wire.
   */
  public static Parameter repeatableQueryParam(final String name, final String description,
      final boolean required) {
    final Parameter param = new Parameter();
    param.setName(name);
    param.setIn("query");
    param.setRequired(required);
    param.setDescription(description);
    param.setStyle(Parameter.StyleEnum.FORM);
    param.setExplode(true);
    param.setSchema(new Schema<>().type("array").items(new Schema<>().type("string")));
    return param;
  }

  public static Schema<Object> object(final String description) {
    final Schema<Object> schema = new Schema<>();
    schema.setType("object");
    schema.setDescription(description);
    return schema;
  }

  public static Schema<String> string(final String description) {
    final Schema<String> schema = new Schema<>();
    schema.setType("string");
    schema.setDescription(description);
    return schema;
  }

  public static Schema<Number> integer(final String description) {
    final Schema<Number> schema = new Schema<>();
    schema.setType("integer");
    schema.setDescription(description);
    return schema;
  }

  /**
   * A floating-point property. Distinct from {@link #integer(String)} because a generated client derives the
   * Java/TypeScript type from it: a vector component or a similarity score documented as {@code integer} tells
   * a client to round the value it is about to send.
   */
  public static Schema<Number> number(final String description) {
    final Schema<Number> schema = new Schema<>();
    schema.setType("number");
    schema.setDescription(description);
    return schema;
  }

  public static Schema<Boolean> bool(final String description) {
    final Schema<Boolean> schema = new Schema<>();
    schema.setType("boolean");
    schema.setDescription(description);
    return schema;
  }

  public static Schema<?> arrayOf(final Schema<?> items, final String description) {
    return new Schema<>().type("array").items(items).description(description);
  }

  /**
   * An object whose keys are not known ahead of time - a record's own properties, a tag map - declared as an
   * open map. Distinct from {@link #object(String)}, which is the starting point for an object whose properties
   * are then spelled out: a {@code type: object} left with neither {@code properties} nor
   * {@code additionalProperties} carries no information at all, so a strict generator emits an empty model and
   * the real content becomes unreachable through typed access (issue #7568).
   */
  public static Schema<Object> freeFormObject(final String description) {
    final Schema<Object> schema = object(description);
    schema.setAdditionalProperties(Boolean.TRUE);
    return schema;
  }

  /**
   * An open map whose keys are not known ahead of time but whose VALUES all have one shape - a tag map of
   * strings, a file-name-to-checksum map, a database-name-to-group-list map.
   * <p>
   * The typed sibling of {@link #freeFormObject(String)}, and the one to reach for whenever the description
   * would have said "as name to value pairs": that phrasing names the value type, and a generator can emit
   * {@code Map&lt;String, T&gt;} from it instead of {@code Map&lt;String, Object&gt;} (issue #7577).
   */
  public static Schema<Object> mapOf(final Schema<?> values, final String description) {
    final Schema<Object> schema = object(description);
    schema.setAdditionalProperties(values);
    return schema;
  }

  /**
   * Any JSON value at all: a scalar, an array, an object, or null.
   * <p>
   * Spelled as a schema with no {@code type} rather than as {@code type: object}, because that is what OpenAPI
   * means by "unconstrained" - a column of a Grafana frame or of a time-series row holds a number, a string or
   * null, and calling that an object tells a generator the one thing it is not (issue #7577).
   */
  public static Schema<Object> anyValue(final String description) {
    final Schema<Object> schema = new Schema<>();
    schema.setDescription(description);
    return schema;
  }

  public static Schema<?> ref(final String componentName) {
    return new Schema<>().$ref("#/components/schemas/" + componentName);
  }

  public static RequestBody jsonBody(final String description, final String componentName, final boolean required) {
    final RequestBody body = new RequestBody();
    body.setDescription(description);
    body.setRequired(required);
    final MediaType mediaType = new MediaType();
    // A body with no named component is an object whose members this document does not enumerate, which is an
    // OPEN map - not a bare 'type: object', which carries no information at all and which a strict generator
    // turns into an empty model (issue #7577).
    mediaType.setSchema(componentName == null ? freeFormObject(null) : ref(componentName));
    body.setContent(new Content().addMediaType(JSON, mediaType));
    return body;
  }

  public static RequestBody rawBody(final String description, final String mediaType, final String format) {
    final RequestBody body = new RequestBody();
    body.setDescription(description);
    body.setRequired(true);
    final MediaType media = new MediaType();
    media.setSchema(new Schema<>().type("string").format(format));
    body.setContent(new Content().addMediaType(mediaType, media));
    return body;
  }

  public static ApiResponse jsonResponse(final String description, final String componentName) {
    final ApiResponse response = new ApiResponse();
    response.setDescription(description);
    final MediaType mediaType = new MediaType();
    // Same rule as jsonBody: an un-named response body is an open map, not an empty model (issue #7577).
    mediaType.setSchema(componentName == null ? freeFormObject(null) : ref(componentName));
    response.setContent(new Content().addMediaType(JSON, mediaType));
    return response;
  }

  public static ApiResponse emptyResponse(final String description) {
    final ApiResponse response = new ApiResponse();
    response.setDescription(description);
    return response;
  }

  public static ApiResponse errorResponse(final String description) {
    return jsonResponse(description, ERROR_REF);
  }

  /**
   * Builds a response set from one success entry plus the error codes named in {@code extraCodes},
   * each mapped to the standard error body with a description derived from the code.
   */
  public static ApiResponses standardResponses(final String successCode, final ApiResponse success,
      final String... extraCodes) {
    final ApiResponses responses = new ApiResponses();
    responses.addApiResponse(successCode, success);
    for (final String code : extraCodes)
      responses.addApiResponse(code, errorResponse(describeStatus(code)));
    return responses;
  }

  private static String describeStatus(final String code) {
    return switch (code) {
      case "400" -> "Bad request";
      case "401" -> "Unauthorized";
      case "403" -> "Forbidden";
      case "404" -> "Not found";
      case "405" -> "Method not allowed";
      case "408" -> "Request timeout: the body ended before it was fully consumed";
      case "409" -> "Conflict";
      case "413" -> "Request body too large";
      case "500" -> "Internal server error";
      case "503" -> "Service unavailable";
      case "504" -> "Gateway timeout";
      default -> "Error " + code;
    };
  }

  public static Operation operation(final String operationId, final String tag, final String summary,
      final String description) {
    final Operation op = new Operation();
    op.setOperationId(operationId);
    op.addTagsItem(tag);
    op.setSummary(summary);
    op.setDescription(description);
    return op;
  }

  /** Marks an operation as reachable without credentials, overriding the root security declaration. */
  public static void publicOperation(final Operation op) {
    op.setSecurity(List.of());
  }

  /** Restricts an operation to HTTP Basic, for handlers that never reach the bearer-token branch. */
  public static void basicAuthOnly(final Operation op) {
    op.setSecurity(List.of(new SecurityRequirement().addList("basicAuth")));
  }
}
