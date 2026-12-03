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
package com.arcadedb.server.http.handler;

import com.arcadedb.ContextConfiguration;
import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.RID;
import com.arcadedb.exception.AlreadyExistsException;
import com.arcadedb.exception.ArithmeticErrorException;
import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.ConcurrentModificationException;
import com.arcadedb.exception.DuplicatedKeyException;
import com.arcadedb.exception.RecordNotFoundException;
import com.arcadedb.exception.SchemaException;
import com.arcadedb.exception.TimeoutException;
import com.arcadedb.exception.TransactionException;
import com.arcadedb.exception.TypeMismatchException;
import com.arcadedb.exception.ValidationException;
import com.arcadedb.integration.backup.BackupException;
import com.arcadedb.integration.importer.ImportException;
import com.arcadedb.serializer.json.JSONObject;
import com.arcadedb.server.BaseGraphServerTest;
import com.arcadedb.server.http.HttpServer;
import com.arcadedb.server.security.ServerSecurityUser;
import io.undertow.server.HttpServerExchange;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.net.http.HttpResponse.BodyHandlers;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13942: {@code import database} over HTTP answered 500 "Internal error" for a refusal the importer raised on the caller's
 * data (a schema, validation, parsing, not-found, already-exists or retryable one). The importer wraps every failure in an
 * {@link ImportException} and the control plane wraps that in a {@link CommandExecutionException}, so the failure sits two levels
 * under the throwable that reaches the HTTP classifier, which unwrapped one level. The arms that search the whole chain (duplicated
 * key, arithmetic, type mismatch, timeout) answered correctly, the others fell to the generic 500.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13942ImportRefusalStatusIT extends BaseGraphServerTest {
  private final HttpClient client = HttpClient.newHttpClient();

  /** What the issue measured: the refusals of the engine, bare and under the chain {@code runImport} builds. */
  private record Refusal(String name, int status, Supplier<RuntimeException> factory) {
  }

  private static List<Refusal> refusals() {
    return List.of(//
        new Refusal("DuplicatedKeyException", 409, () -> new DuplicatedKeyException("idx", "[1]", new RID(1, 1))),
        new Refusal("AlreadyExistsException", 409,
            () -> new AlreadyExistsException(AlreadyExistsException.Kind.TYPE, "Type 'X' already exists")),
        new Refusal("RecordNotFoundException", 404, () -> new RecordNotFoundException("Record not found", new RID(1, 1))),
        new Refusal("SchemaException", 400, () -> new SchemaException("Type 'X' not found")),
        new Refusal("ValidationException", 400, () -> new ValidationException(ValidationException.Kind.NOT_NULL, "cannot be null")),
        new Refusal("TypeMismatchException", 400, () -> new TypeMismatchException("wrong type")),
        new Refusal("ArithmeticErrorException", 400, () -> new ArithmeticErrorException("/ by zero")),
        new Refusal("TimeoutException", 400, () -> new TimeoutException("Timeout expired")),
        new Refusal("IllegalArgumentException", 400, () -> new IllegalArgumentException("bad value")),
        new Refusal("CommandParsingException", 400, () -> new CommandParsingException("bad syntax")),
        new Refusal("ConcurrentModificationException", 503, () -> new ConcurrentModificationException("conflict")));
  }

  // Regression: #13942 a refusal under the importer's wrapper and the control plane's is answered as it is bare
  @Test
  void aRefusalIsAnsweredTheSameWhateverTheWrappersAroundIt() {
    final ClassifyingHandler handler = new ClassifyingHandler(getServer(0).getHttpServer());
    final List<String> wrong = new ArrayList<>();

    for (final Refusal refusal : refusals()) {
      final List<RuntimeException> shapes = List.of(//
          refusal.factory().get(),
          new CommandExecutionException("Error importing database 'shop'", refusal.factory().get()),
          // what runImport builds
          new CommandExecutionException("Error importing database 'shop'",
              new ImportException("Error on parsing source 'file:///x.jsonl'", refusal.factory().get())),
          // the JSONL importer wraps the record it could not load once more
          new CommandExecutionException("Error importing database 'shop'", new ImportException("Error on parsing source 'x'",
              new ImportException("Error on importing 'd' record", refusal.factory().get()))),
          new TransactionException("Error on executing command", new CommandExecutionException("Error importing database 'shop'",
              new ImportException("Error on parsing source 'x'", refusal.factory().get()))));

      for (final RuntimeException shape : shapes) {
        final int status = handler.classifyError(shape).status();
        if (status != refusal.status())
          wrong.add(refusal.name() + " under " + describe(shape) + " -> " + status + " (expected " + refusal.status() + ")");
      }
    }

    assertThat(wrong).isEmpty();
  }

  // Regression: #13942 the reported throwable is the refusal, so the body names the exception the client can rebuild
  @Test
  void theRefusalIsTheThrowableReportedToTheClient() {
    final ClassifyingHandler handler = new ClassifyingHandler(getServer(0).getHttpServer());

    final AbstractServerHttpHandler.ErrorClassification classification = handler.classifyError(
        new CommandExecutionException("Error importing database 'shop'",
            new ImportException("Error on parsing source 'x'", new SchemaException("Type 'X' not found"))));

    assertThat(classification.status()).isEqualTo(400);
    assertThat(classification.message()).isEqualTo("Schema error");
    assertThat(classification.reported()).isInstanceOf(SchemaException.class);
    assertThat(classification.logKind()).isEqualTo(AbstractServerHttpHandler.ErrorLogKind.USER);
  }

  /** A failure that is the server's stays a 500 under the same wrappers: only what the engine classifies as the caller's moves. */
  @Test
  void aServerFaultUnderTheSameWrappersStaysA500() {
    final ClassifyingHandler handler = new ClassifyingHandler(getServer(0).getHttpServer());

    for (final Supplier<RuntimeException> fault : List.<Supplier<RuntimeException>>of(//
        () -> new IllegalStateException("unexpected internal state"),
        () -> new UncheckedIOException(new IOException("disk full")),
        // a schema failure that carries what broke under it is the server's
        () -> new SchemaException("Error on adding new item to the dictionary", new IOException("disk full")))) {
      final RuntimeException wrapped = new CommandExecutionException("Error importing database 'shop'",
          new ImportException("Error on parsing source 'x'", new ImportException("Error on importing 'd' record", fault.get())));

      final AbstractServerHttpHandler.ErrorClassification classification = handler.classifyError(wrapped);

      assertThat(classification.status()).as(fault.get().getClass().getSimpleName()).isEqualTo(500);
    }
  }

  /**
   * Only the wrappers that carry no classification of their own are looked through: the failure of a statement that names what it
   * was doing (the {@code BACKUP} statement raises a {@link CommandExecutionException} around the reflective call into the
   * integration module) keeps the 500 of issue #2244, whatever refusal the module raised under it.
   */
  @Test
  void aStatementFailureUnderAnotherWrapperStaysA500() {
    final ClassifyingHandler handler = new ClassifyingHandler(getServer(0).getHttpServer());

    final RuntimeException refusal = new IllegalArgumentException("Backup file cannot contain path change because the directory is specified",
        new IOException("Invalid file name '../backup.zip'"));
    final BackupException backupFailure = new BackupException("Error during backup of database 'shop' to file 'file://../backup.zip'",
        refusal);

    final List<RuntimeException> shapes = List.of(//
        // what the BACKUP statement raises: the reflective call is not unwrapped
        new CommandExecutionException("Backup failed for database 'shop' to directory 'x'", new InvocationTargetException(backupFailure)),
        new CommandExecutionException("Backup failed for database 'shop' to directory 'x'", backupFailure),
        new TransactionException("Error on executing command",
            new CommandExecutionException("Backup failed for database 'shop' to directory 'x'", new InvocationTargetException(backupFailure))));

    for (final RuntimeException shape : shapes) {
      final AbstractServerHttpHandler.ErrorClassification classification = handler.classifyError(shape);

      assertThat(classification.status()).as(describe(shape)).isEqualTo(500);
      assertThat(classification.reported()).as(describe(shape)).isInstanceOf(CommandExecutionException.class);
    }
  }

  /** End to end, as the issue reports it: the importer refuses a record naming a type the file did not define. */
  @Test
  void importDatabaseOfARecordOfAnUnknownTypeIsABadRequest() throws Exception {
    final String name = "imp13942";
    final File source = new File("target/issue13942-unknown-type.jsonl");
    Files.writeString(source.toPath(), "{\"t\":\"d\",\"c\":{\"r\":\"#1:0\",\"t\":\"NoSuchType13942\",\"p\":{}}}\n",
        StandardCharsets.UTF_8);
    try {
      final HttpResponse<String> response = executeServerCommand("import database " + name + " file://" + source.getAbsolutePath());

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(new JSONObject(response.body()).getString("exception")).isEqualTo(SchemaException.class.getName());
    } finally {
      source.delete();
      // A failed import leaves the database it created, on purpose
      if (getServer(0).existsDatabase(name)) {
        executeServerCommand("drop database " + name);
      }
    }
  }

  @Override
  protected void onServerConfiguration(final ContextConfiguration config) {
    super.onServerConfiguration(config);
    // The import names a local file, which the SSRF guard refuses by default
    config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);
  }

  private static String describe(final Throwable shape) {
    final StringBuilder chain = new StringBuilder(shape.getClass().getSimpleName());
    for (Throwable cause = shape.getCause(); cause != null; cause = cause.getCause())
      chain.append(" > ").append(cause.getClass().getSimpleName());
    return chain.toString();
  }

  private HttpResponse<String> executeServerCommand(final String command) throws Exception {
    final HttpRequest request = HttpRequest.newBuilder()
        .uri(new URI(getServerHttpUrl(0, "/api/v1/server")))
        .header("Authorization",
            "Basic " + Base64.getEncoder().encodeToString(("root:" + DEFAULT_PASSWORD_FOR_TESTS).getBytes(StandardCharsets.UTF_8)))
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
        .build();

    return client.send(request, BodyHandlers.ofString());
  }

  private static final class ClassifyingHandler extends AbstractServerHttpHandler {
    private ClassifyingHandler(final HttpServer httpServer) {
      super(httpServer);
    }

    @Override
    protected ExecutionResponse execute(final HttpServerExchange exchange, final ServerSecurityUser user, final JSONObject payload) {
      throw new UnsupportedOperationException();
    }
  }
}
