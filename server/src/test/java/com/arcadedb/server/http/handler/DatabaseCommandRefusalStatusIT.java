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
import com.arcadedb.engine.ComponentFile;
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
import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.File;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.lang.reflect.InvocationTargetException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse.BodyHandlers;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Base64;
import java.util.List;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatCode;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.assertj.core.api.Assumptions.assumeThat;

/**
 * The status a {@code create database} or {@code import database} server command answers when it refuses the caller's input: a
 * 4xx, never a 500.
 * <p>
 * Each nested class keeps its own server fixture.
 */
class DatabaseCommandRefusalStatusIT {
  // Regression: #12801
  // {@code create database} answered HTTP 500 for a name the caller got wrong when the name held a {@code *} (the engine
  // refuses it after the server's own check let it through) or was longer than a file name can be (the directory cannot be created).
  // Every other refused name answers 400, and so must these.
  @Nested
  class CreateDatabaseName extends BaseGraphServerTest {
    private final HttpClient client = HttpClient.newHttpClient();

    @ParameterizedTest
    @ValueSource(strings = { "star*name", "*", "trailing*" })
    void aNameWithAStarIsRefusedAsABadRequest(final String name) throws Exception {
      final HttpResponse<String> response = executeServerCommand("create database " + name);

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(executeServerCommand("list databases").body()).doesNotContain(name);
    }

    @Test
    void aNameLongerThanAFileNameIsRefusedAsABadRequest() throws Exception {
      final String name = "x".repeat(256);

      final HttpResponse<String> response = executeServerCommand("create database " + name);

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(response.body()).as("the reply does not echo the whole path").doesNotContain(name);
    }

    /**
     * 100 characters, 300 bytes in UTF-8: past what a file name holds where the limit is in bytes (ext4, XFS) and within it
     * where it is in characters (APFS, NTFS). So the file system decides, and the server only never calls its refusal a server fault.
     */
    @Test
    void aNameOfMultiByteCharactersIsCreatedOrRefusedAsABadRequestAsTheFileSystemDecides() throws Exception {
      final String name = "\u65e5".repeat(100);

      // Asked of the file system itself, so that a limit of the server's own on a name this file system takes is a red run
      final Path directory = new File(
          getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), name).toPath();
      boolean accepted;
      try {
        Files.delete(Files.createDirectory(directory));
        accepted = true;
      } catch (final IOException e) {
        accepted = false;
      }

      final HttpResponse<String> response = executeServerCommand("create database " + name);
      try {
        assertThat(response.statusCode()).as("the file system takes the name: %s, body=%s", accepted, response.body())
            .isEqualTo(accepted ? 200 : 400);
        if (!accepted)
          assertThat(response.body()).as("the reply does not echo the whole path").doesNotContain(name);
      } finally {
        if (response.statusCode() == 200)
          executeServerCommand("drop database " + name);
      }
    }

    /**
     * The name check is also the gate of every open, backup and drop, so it must not carry a length limit of its own: a database
     * whose name its file system accepted (APFS and NTFS take these 300 bytes) would no longer be opened, backed up or dropped.
     */
    @Test
    void theNameCheckSharedWithOpenAndDropHasNoLengthLimitOfItsOwn() {
      assertThatCode(() -> getServer(0).checkDatabaseNameIsValid("\u65e5".repeat(100))).doesNotThrowAnyException();
      assertThatCode(() -> getServer(0).checkDatabaseNameIsValid("y".repeat(300))).doesNotThrowAnyException();
    }

    /**
     * The console, gRPC, open, backup and drop go through the same check without the HTTP handler in front of it: the refusal of a
     * {@code *} is the check's own, and it is the caller's mistake there too.
     */
    @ParameterizedTest
    @ValueSource(strings = { "a*b", "*", "trailing*" })
    void theSharedNameCheckRefusesAStar(final String name) {
      assertThatThrownBy(() -> getServer(0).checkDatabaseNameIsValid(name)).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("invalid characters");
    }

    /**
     * A long name is not what failed when the databases directory of the server (the parent of the new database's directory)
     * takes no new directory at all: that stays a server fault (500), whatever the length of the name.
     */
    @Test
    void aLongNameIsNotBlamedWhenTheDatabasesDirectoryTakesNoNewDirectory() throws Exception {
      final File databasesDirectory = new File(
          getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
      assumeThat(databasesDirectory.setWritable(false)).as("the directory can be made read-only").isTrue();
      try {
        // Whoever ignores the permission (root) still creates the database, and there is no failure to classify
        assumeThat(Files.isWritable(databasesDirectory.toPath())).isFalse();

        for (final String name : new String[] { "x".repeat(256), "\u65e5".repeat(100) }) {
          final HttpResponse<String> response = executeServerCommand("create database " + name);

          assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(500);
        }
      } finally {
        databasesDirectory.setWritable(true);
      }
    }

    @Test
    void aLongNameWithinEveryFileSystemLimitStillWorks() throws Exception {
      final String name = "y".repeat(100);
      try {
        assertThat(executeServerCommand("create database " + name).statusCode()).isEqualTo(200);
      } finally {
        executeServerCommand("drop database " + name);
      }
    }

    private HttpResponse<String> executeServerCommand(final String command) throws Exception {
      final HttpRequest request = HttpRequest.newBuilder()
          .uri(new URI(getServerHttpUrl("/api/v1/server")))
          .POST(HttpRequest.BodyPublishers.ofString(new JSONObject().put("command", command).toString()))
          .setHeader("Authorization",
              "Basic " + Base64.getEncoder().encodeToString(("root:" + BaseGraphServerTest.DEFAULT_PASSWORD_FOR_TESTS).getBytes()))
          .build();

      return client.send(request, BodyHandlers.ofString());
    }
  }

  // Regression: #14612
  // {@code create database what?} answered 200 and created a database that no HTTP request could address afterwards,
  // because the path template of the HTTP server ends the {@code {database}} segment at the decoded {@code ?}. A request meant for
  // {@code hs_q?x} even ran on {@code hs_q} when that database existed. A name that cannot be reached is refused when it is given to
  // a NEW database; a database that already has one keeps working through the commands that read the name from the command text.
  @Nested
  class QuestionMarkInADatabaseName extends BaseGraphServerTest {
    private final HttpClient client = HttpClient.newHttpClient();

    @ParameterizedTest
    @ValueSource(strings = { "what?", "a?b", "?b", "trailing?" })
    void createDatabaseRefusesANameWithAQuestionMark(final String name) throws Exception {
      final HttpResponse<String> response = executeServerCommand("create database " + name);

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(response.body()).contains("'?'");
      assertThat(getServer(0).existsDatabase(name)).isFalse();
      assertThat(new File(databasesDirectory(), name)).doesNotExist();
      assertThat(executeServerCommand("list databases").body()).doesNotContain(name);
    }

    @Test
    void importDatabaseRefusesANameWithAQuestionMarkBeforeCreatingAnything() throws Exception {
      final String url = "file://" + new File("target/issue14612-never-read.zip").getAbsolutePath();

      for (final String name : new String[] { "imp?", "i?mp" }) {
        final HttpResponse<String> response = executeServerCommand("import database " + name + " " + url);

        assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
        assertThat(response.body()).contains("'?'");
        assertThat(new File(databasesDirectory(), name)).doesNotExist();
      }
    }

    @Test
    void restoreDatabaseRefusesANameWithAQuestionMark() throws Exception {
      final String url = "file://" + new File("target/issue14612-never-read.zip").getAbsolutePath();

      final HttpResponse<String> response = executeServerCommand("restore database res? " + url);

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(response.body()).contains("'?'");
      assertThat(new File(databasesDirectory(), "res?")).doesNotExist();
    }

    @Test
    void restoreBackupRefusesATargetWithAQuestionMark() throws Exception {
      final HttpResponse<String> response = executeServerCommand(
          "restore backup " + getDatabaseName() + " never-read.zip as target?");

      assertThat(response.statusCode()).as("body=%s", response.body()).isEqualTo(400);
      assertThat(response.body()).contains("'?'");
      assertThat(new File(databasesDirectory(), "target?")).doesNotExist();
    }

    /** A database that has such a name already (made before the refusal) is not locked out of the commands that can still reach it. */
    @Test
    void aDatabaseThatAlreadyHasAQuestionMarkCanStillBeDropped() throws Exception {
      final String name = "legacy?name";
      // Not through the HTTP command: that is the entry point which refuses the name now
      getServer(0).createDatabase(name, ComponentFile.MODE.READ_WRITE);
      assertThat(getServer(0).existsDatabase(name)).isTrue();

      final HttpResponse<String> dropped = executeServerCommand("drop database " + name);

      assertThat(dropped.statusCode()).as("body=%s", dropped.body()).isEqualTo(200);
      assertThat(getServer(0).existsDatabase(name)).isFalse();
    }

    /** The gate of every open, backup and drop does not refuse it, which is what keeps such a database reachable. */
    @Test
    void onlyTheGateOfANewNameRefusesAQuestionMark() {
      assertThatCode(() -> getServer(0).checkDatabaseNameIsValid("a?b")).doesNotThrowAnyException();

      assertThatThrownBy(() -> getServer(0).checkNewDatabaseNameIsValid("a?b")).isInstanceOf(IllegalArgumentException.class)
          .hasMessageContaining("'?'");

      // every other character a name can hold is reachable once percent-encoded, so the new gate takes it as it always did
      for (final String name : new String[] { "a#b", "a b", "a%b", "a;b", "a&b", "a=b", "a+b", "a'b", "café" })
        assertThatCode(() -> getServer(0).checkNewDatabaseNameIsValid(name)).as(name).doesNotThrowAnyException();
    }

    @Override
    protected void onServerConfiguration(final ContextConfiguration config) {
      super.onServerConfiguration(config);
      // The restore and import tests name a local file, which the SSRF guard refuses by default before the name is looked at
      config.setValue(GlobalConfiguration.SERVER_RESTORE_IMPORT_ALLOW_LOCAL_URLS, true);
    }

    private File databasesDirectory() {
      return new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY));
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
  }

  // Regression: #13942
  // {@code import database} over HTTP answered 500 "Internal error" for a refusal the importer raised on the caller's
  // data (a schema, validation, parsing, not-found, already-exists or retryable one). The importer wraps every failure in an
  // {@link ImportException} and the control plane wraps that in a {@link CommandExecutionException}, so the failure sits two levels
  // under the throwable that reaches the HTTP classifier, which unwrapped one level. The arms that search the whole chain (duplicated
  // key, arithmetic, type mismatch, timeout) answered correctly, the others fell to the generic 500.
  @Nested
  class ImportRefusal extends BaseGraphServerTest {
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
}
