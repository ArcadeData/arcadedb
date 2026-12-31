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

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.Database;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import com.arcadedb.server.ServerPlugin;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.StatusRuntimeException;
import io.grpc.stub.MetadataUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

// Regression: #14670
/**
 * Issue #14670: a SQL {@code BEGIN} (or an openCypher {@code START TRANSACTION}) inside a gRPC client transaction opens a nested
 * transaction on the thread of the client transaction. {@code CommitTransaction} committed only that nested transaction and
 * answered {@code committed=true}: the writes made before the {@code BEGIN} were lost with the thread. The nested transaction
 * ends with the statement that opened it now, as it ends with its request over HTTP: the statements after the {@code BEGIN} run in
 * the client transaction, see what it wrote before, and one commit publishes all of it or nothing.
 */
public class Issue14670GrpcNestedBeginCommitTest extends BaseGrpcServerTest {
  private static final String TYPE = "D14670";

  private ManagedChannel                                  channel;
  private ArcadeDbServiceGrpc.ArcadeDbServiceBlockingStub stub;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GrpcServer:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void setupGrpcClient() {
    channel = ManagedChannelBuilder.forAddress("localhost", getServerGrpcPort()).usePlaintext().build();
    final Metadata headers = new Metadata();
    headers.put(Metadata.Key.of("x-arcade-user", Metadata.ASCII_STRING_MARSHALLER), "root");
    headers.put(Metadata.Key.of("x-arcade-password", Metadata.ASCII_STRING_MARSHALLER), DEFAULT_PASSWORD_FOR_TESTS);
    headers.put(Metadata.Key.of("x-arcade-database", Metadata.ASCII_STRING_MARSHALLER), getDatabaseName());
    stub = ArcadeDbServiceGrpc.newBlockingStub(channel).withInterceptors(MetadataUtils.newAttachHeadersInterceptor(headers));

    final DocumentType type = getServerDatabase(0, getDatabaseName()).getSchema().createDocumentType(TYPE);
    type.createProperty("k", Type.STRING);
    type.createTypeIndex(Schema.INDEX_TYPE.LSM_TREE, true, "k");
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @ParameterizedTest
  @CsvSource({ "sql,BEGIN", "opencypher,START TRANSACTION" })
  void theCommitStoresTheWritesBeforeAndAfterTheNestedBegin(final String language, final String begin) {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command(language, begin, tx);
    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getCommitted()).isTrue();

    assertThat(keys()).containsExactly("after", "before");
  }

  @ParameterizedTest
  @CsvSource({ "sql,BEGIN", "opencypher,START TRANSACTION" })
  void theRollbackStoresNothing(final String language, final String begin) {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command(language, begin, tx);
    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);

    assertThat(stub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getRolledBack()).isTrue();

    assertThat(keys()).isEmpty();
  }

  @ParameterizedTest
  @CsvSource({ "sql,BEGIN", "opencypher,START TRANSACTION" })
  void aStatementAfterTheNestedBeginSeesTheWritesBeforeIt(final String language, final String begin) {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command(language, begin, tx);
    // In a transaction of its own the UPDATE found no record, and stored nothing
    command("sql", "UPDATE " + TYPE + " SET k = 'changed' WHERE k = 'before'", tx);

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getCommitted()).isTrue();

    assertThat(keys()).containsExactly("changed");
  }

  /**
   * The same key written before and after the BEGIN: with one transaction per level, the level of the BEGIN committed its copy and
   * the client's own then failed on the duplicate, so the client was told of a failure that had stored half of what it wrote.
   */
  @ParameterizedTest
  @CsvSource({ "sql,BEGIN", "opencypher,START TRANSACTION" })
  void aDuplicateKeyAcrossTheNestedBeginStoresNothing(final String language, final String begin) {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'x'", tx);
    command(language, begin, tx);

    boolean committed;
    try {
      command("sql", "INSERT INTO " + TYPE + " SET k = 'x'", tx);
      committed = stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
          .build()).getCommitted();
    } catch (final StatusRuntimeException e) {
      committed = false;
    }

    assertThat(committed).isFalse();
    assertThat(keys()).isEmpty();
  }

  /**
   * A script that begins a transaction, writes in it and does not end it is refused by the script engine. Guard: the level it left
   * goes with the failed statement, and the transaction ends as after any failed statement, with nothing stored.
   */
  @Test
  void aScriptThatLeavesItsTransactionOpenStoresNothing() {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);

    assertThatThrownBy(() -> command("sqlscript", "BEGIN; INSERT INTO " + TYPE + " SET k = 'script';", tx))
        .isInstanceOf(StatusRuntimeException.class);

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getCommitted()).isFalse();
    assertThat(keys()).isEmpty();
  }

  /**
   * A statement that fails while the transaction it began is still open: the failed statement ends the client transaction, and
   * takes every level with it, the one the script left included.
   */
  @Test
  void aScriptThatFailsInsideItsOwnTransactionStoresNothing() {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);

    assertThatThrownBy(
        () -> command("sqlscript", "BEGIN; INSERT INTO " + TYPE + " SET k = 'script'; INSERT INTO NoSuchType14670 SET k = 1; COMMIT;",
            tx)).isInstanceOf(StatusRuntimeException.class);

    assertThat(stub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getRolledBack()).isTrue();
    assertThat(keys()).isEmpty();
  }

  /**
   * A statement that returns with writes in a transaction it began. The SQL script engine refuses such a block itself, so the
   * statement is run here as the service runs any other, on the thread of the transaction: what it wrote cannot join the client
   * transaction and is rolled back with its level, so it is answered as failed, not as done, and the client transaction ends as
   * after any failed statement.
   */
  @Test
  void aStatementThatReturnsWithWritesInATransactionItBeganIsRefused() {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);

    final ArcadeDbGrpcService service = grpcService();
    final ArcadeDbGrpcService.TransactionContext txCtx = service.getActiveTransactionForTesting(tx.getTransactionId());
    assertThat(txCtx).isNotNull();

    assertThatThrownBy(() -> service.submitToActiveTransaction(txCtx, () -> {
      txCtx.db.begin();
      txCtx.db.command("sql", "INSERT INTO " + TYPE + " SET k = 'nested'");
      return null;
    }).get()).isInstanceOf(ExecutionException.class).hasCauseInstanceOf(CommandSemanticException.class)
        .hasMessageContaining("did not end it");

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getCommitted()).isFalse();
    assertThat(keys()).isEmpty();
  }

  /** A script that ends the transaction it began leaves the client transaction as it was: it goes on, and commits. */
  @Test
  void aScriptThatEndsItsTransactionLeavesTheClientTransactionOpen() {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command("sqlscript", "BEGIN; INSERT INTO " + TYPE + " SET k = 'script'; COMMIT;", tx);
    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getCommitted()).isTrue();

    assertThat(keys()).containsExactly("after", "before", "script");
  }

  // --- helpers ---

  private TransactionContext begin() {
    final String txId = stub.beginTransaction(BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).build()).getTransactionId();
    return TransactionContext.newBuilder().setTransactionId(txId).setDatabase(getDatabaseName()).build();
  }

  private void command(final String language, final String command, final TransactionContext tx) {
    assertThat(stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setLanguage(language).setCommand(command).setTransaction(tx).build()).getSuccess()).isTrue();
  }

  private ArcadeDbGrpcService grpcService() {
    for (final ServerPlugin plugin : getServer(0).getPlugins())
      if (plugin instanceof GrpcServerPlugin grpcPlugin)
        return grpcPlugin.getService();
    throw new IllegalStateException("GrpcServerPlugin not found");
  }

  private DatabaseCredentials credentials() {
    return DatabaseCredentials.newBuilder().setUsername("root").setPassword(DEFAULT_PASSWORD_FOR_TESTS).build();
  }

  private List<String> keys() {
    final Database database = getServerDatabase(0, getDatabaseName());
    final List<String> keys = new ArrayList<>();
    try (final ResultSet rs = database.query("sql", "SELECT k FROM " + TYPE + " ORDER BY k")) {
      while (rs.hasNext())
        keys.add(rs.next().getProperty("k"));
    }
    return keys;
  }
}
