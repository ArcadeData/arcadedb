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
import com.arcadedb.schema.Schema;
import com.arcadedb.schema.Type;
import io.grpc.ManagedChannel;
import io.grpc.ManagedChannelBuilder;
import io.grpc.Metadata;
import io.grpc.stub.MetadataUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

// Regression: #14670
/**
 * Issue #14670: a SQL {@code BEGIN} (or an openCypher {@code START TRANSACTION}) inside a gRPC client transaction opens a nested
 * transaction on the thread of the client transaction. {@code CommitTransaction} committed only that nested transaction and
 * answered {@code committed=true}: the writes made before the {@code BEGIN} were lost with the thread. Every level is committed
 * now, as HTTP stores every write of the same steps.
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
