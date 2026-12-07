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
package com.arcadedb.remote.grpc;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.database.RID;
import com.arcadedb.query.sql.executor.Result;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.util.Calendar;
import java.util.GregorianCalendar;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #13937, gRPC side: a {@link Calendar} bound through the gRPC client travelled as the debug text of the
 * {@code GregorianCalendar}, so an undeclared property stored a STRING no reader can parse back. It now binds as the DATETIME the
 * embedded API stores for it.
 *
 * @author lvca (l.garulli@arcadedata.com)
 */
class Issue13937GrpcCalendarIT extends BaseGrpcClientServerTest {

  private RemoteGrpcServer   grpcServer;
  private RemoteGrpcDatabase grpc;

  @Override
  public void setTestConfiguration() {
    super.setTestConfiguration();
    GlobalConfiguration.SERVER_PLUGINS.setValue("GRPC:com.arcadedb.server.grpc.GrpcServerPlugin");
  }

  @BeforeEach
  void open() {
    grpcServer = new RemoteGrpcServer("localhost", getServerGrpcPort(), "root", DEFAULT_PASSWORD_FOR_TESTS, true, List.of());
    grpc = new RemoteGrpcDatabase(grpcServer, "localhost", getServerGrpcPort(), getServerHttpPort(), getDatabaseName(), "root",
        DEFAULT_PASSWORD_FOR_TESTS);
    grpc.command("sql", "CREATE VERTEX TYPE V13937 IF NOT EXISTS");
    grpc.command("sql", "DELETE FROM V13937");
  }

  @AfterEach
  @Override
  public void endTest() {
    if (grpc != null)
      grpc.close();
    if (grpcServer != null)
      grpcServer.close();
    GlobalConfiguration.SERVER_PLUGINS.setValue("");
    super.endTest();
  }

  private static Calendar calendar() {
    final Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"));
    calendar.setTimeInMillis(1709212455123L);
    return calendar;
  }

  @Test
  void aParameterOfAnUndeclaredPropertyStoresADatetimeNotTheDebugText() {
    final RID rid = grpc.command("sql", "INSERT INTO V13937 SET p = :v", Map.of("v", calendar())).next().getIdentity().get();

    final Result row = grpc.query("sql", "SELECT p.type() AS t, p.asString() AS s FROM " + rid).next();
    assertThat(row.<String>getProperty("t")).isEqualTo("DATETIME");
    assertThat(row.<String>getProperty("s")).startsWith("2024-02-29T13:14:15.123");
    assertThat(grpc.query("sql", "SELECT count(*) AS c FROM V13937 WHERE p = :v", Map.of("v", calendar())).next()
        .<Number>getProperty("c").longValue()).isEqualTo(1L);
  }
}
