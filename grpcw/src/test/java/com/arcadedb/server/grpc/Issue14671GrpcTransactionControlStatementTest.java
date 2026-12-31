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
import com.arcadedb.query.sql.executor.ResultSet;
import com.arcadedb.schema.DocumentType;
import com.arcadedb.schema.Type;
import com.arcadedb.server.ServerPlugin;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #14671
/**
 * Issue #14671: a {@code COMMIT} or {@code ROLLBACK} statement inside a gRPC client transaction ended the transaction, and the
 * client transaction went on with no transaction. Each later write committed on its own, and {@code RollbackTransaction} answered
 * {@code rolled_back=true} and undid nothing. The client transaction now goes on in a new transaction after such a statement.
 */
public class Issue14671GrpcTransactionControlStatementTest extends BaseGrpcServerTest {
  private static final String TYPE = "D14671";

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
  }

  @AfterEach
  void shutdownGrpcClient() throws InterruptedException {
    if (channel != null) {
      channel.shutdown();
      channel.awaitTermination(5, TimeUnit.SECONDS);
    }
  }

  @ParameterizedTest
  @CsvSource({ "sql,COMMIT,true", "sql,ROLLBACK,false", "opencypher,COMMIT,true", "opencypher,ROLLBACK,false" })
  void theWritesAfterTheStatementStayInTheTransactionAndRollBack(final String language, final String statement,
      final boolean commits) {
    final TransactionContext tx = begin();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command(language, statement, tx);
    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);

    final List<String> expected = commits ? List.of("before") : List.of();
    // the write after the statement is in the new transaction: no other client sees it yet
    assertThat(keys()).isEqualTo(expected);

    assertThat(stub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getRolledBack()).isTrue();
    assertThat(keys()).isEqualTo(expected);
  }

  @ParameterizedTest
  @CsvSource({ "sql,COMMIT", "sql,ROLLBACK", "opencypher,COMMIT" })
  void theWritesAfterTheStatementAreStoredByTheCommit(final String language, final String statement) {
    final TransactionContext tx = begin();

    command(language, statement, tx);
    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);
    assertThat(keys()).isEmpty();

    assertThat(stub.commitTransaction(CommitTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getCommitted()).isTrue();
    assertThat(keys()).containsExactly("after");
  }

  /** The transaction the client transaction goes on in is the client's, as the one BeginTransaction opened (issue #10040). */
  @ParameterizedTest
  @CsvSource({ "sql,COMMIT", "sql,ROLLBACK", "opencypher,COMMIT", "opencypher,ROLLBACK" })
  void theNewTransactionIsClientManaged(final String language, final String statement) {
    final TransactionContext tx = begin();
    final ArcadeDbGrpcService.TransactionContext txCtx = grpcService().getActiveTransactionForTesting(tx.getTransactionId());
    assertThat(txCtx).isNotNull();
    assertThat(txCtx.engineTransaction.isClientManaged()).isTrue();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command(language, statement, tx);

    assertThat(txCtx.engineTransaction.isActive()).isTrue();
    assertThat(txCtx.engineTransaction.isClientManaged()).isTrue();

    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);
    assertThat(keys()).doesNotContain("after");
    assertThat(stub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getRolledBack()).isTrue();
    assertThat(keys()).doesNotContain("after");
  }

  /**
   * A COMMIT that ends a transaction the same command began leaves the client's own open (issue #14670): it is not taken for
   * one that ended the client's, and what the client wrote around the block still rolls back.
   */
  @Test
  void aCommitOfABlockTheCommandBeganLeavesTheClientTransactionAsItWas() {
    final TransactionContext tx = begin();
    final ArcadeDbGrpcService.TransactionContext txCtx = grpcService().getActiveTransactionForTesting(tx.getTransactionId());
    assertThat(txCtx).isNotNull();
    final com.arcadedb.database.TransactionContext engineTx = txCtx.engineTransaction;

    command("sql", "INSERT INTO " + TYPE + " SET k = 'before'", tx);
    command("sqlscript", "BEGIN; INSERT INTO " + TYPE + " SET k = 'script'; COMMIT;", tx);
    command("sql", "INSERT INTO " + TYPE + " SET k = 'after'", tx);

    assertThat(txCtx.engineTransaction).isSameAs(engineTx);
    assertThat(engineTx.isActive()).isTrue();
    assertThat(keys()).doesNotContain("before", "after");

    assertThat(stub.rollbackTransaction(RollbackTransactionRequest.newBuilder().setCredentials(credentials()).setTransaction(tx)
        .build()).getRolledBack()).isTrue();
    assertThat(keys()).doesNotContain("before", "after");
  }

  // --- helpers ---

  private ArcadeDbGrpcService grpcService() {
    for (final ServerPlugin plugin : getServer(0).getPlugins())
      if (plugin instanceof GrpcServerPlugin grpcPlugin)
        return grpcPlugin.getService();
    throw new IllegalStateException("GrpcServerPlugin not found");
  }


  private TransactionContext begin() {
    final String txId = stub.beginTransaction(BeginTransactionRequest.newBuilder().setDatabase(getDatabaseName())
        .setCredentials(credentials()).build()).getTransactionId();
    return TransactionContext.newBuilder().setTransactionId(txId).setDatabase(getDatabaseName()).build();
  }

  private void command(final String language, final String command, final TransactionContext tx) {
    assertThat(stub.executeCommand(ExecuteCommandRequest.newBuilder().setDatabase(getDatabaseName()).setCredentials(credentials())
        .setLanguage(language).setCommand(command).setTransaction(tx).build()).getSuccess()).isTrue();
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
