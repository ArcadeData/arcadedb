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

import com.arcadedb.exception.CommandExecutionException;
import com.arcadedb.exception.CommandParsingException;
import com.arcadedb.exception.CommandSemanticException;
import com.arcadedb.exception.UnknownProcedureException;
import com.arcadedb.server.ArcadeDBServer;
import io.grpc.Status;
import io.grpc.StatusRuntimeException;
import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Issue #15765: in production mode the gRPC surface answers the refusal of the statement of the call at compilation (a syntax
 * error, an unknown function or procedure, an undefined variable) in full, as it names nothing but the client's own text, and keeps
 * concealing what fails while a statement runs.
 *
 * @author Luca Garulli (l.garulli@arcadedata.com)
 */
class Issue15765GrpcCompileRefusalTest {
  private static final String STATEMENT = "MATCH (n) RETURN m";

  @Test
  void theRefusalOfTheStatementOfTheCallIsAnsweredInFullInProductionMode() {
    final CommandSemanticException refusal = new CommandSemanticException("UndefinedVariable: Variable 'm' not defined");
    refusal.setCompiledStatement(STATEMENT);

    final StatusRuntimeException status = GrpcErrorMapper.toStatusRuntimeException(refusal, "ExecuteQuery", null, STATEMENT, true);

    assertThat(status.getStatus().getCode()).isEqualTo(Status.Code.INVALID_ARGUMENT);
    assertThat(status.getStatus().getDescription()).isEqualTo("ExecuteQuery: UndefinedVariable: Variable 'm' not defined");
  }

  @Test
  void anUnknownProcedureKeepsItsTextAndItsClassWhenAnEngineWrapperCarriesIt() {
    final UnknownProcedureException refusal = new UnknownProcedureException("no.such.proc", "Unknown procedure/function: no.such.proc");
    refusal.setCompiledStatement("CALL no.such.proc()");
    final CommandExecutionException wrapped = new CommandExecutionException("Error executing Cypher command: CALL no.such.proc()", refusal);

    final StatusRuntimeException status = GrpcErrorMapper.toStatusRuntimeException(wrapped, "ExecuteCommand", null,
        "CALL no.such.proc()", true);

    assertThat(status.getStatus().getDescription()).contains("Unknown procedure/function: no.such.proc");
    assertThat(status.getTrailers().get(GrpcErrorMapper.EXCEPTION_CLASS_KEY)).isEqualTo(UnknownProcedureException.class.getName());
  }

  /** point() words its refusal while the statement runs, quoting what it read: the class is the same, the failure is not a refusal. */
  @Test
  void aFailureWhileTheStatementRunsStaysConcealed() {
    final CommandSemanticException runtime = new CommandSemanticException("point() 'crs' stored-secret-15765 and 'srid' 7203 do not match");

    final StatusRuntimeException status = GrpcErrorMapper.toStatusRuntimeException(runtime, "ExecuteQuery", null, STATEMENT, true);

    assertThat(status.getStatus().getDescription()).isEqualTo("ExecuteQuery: " + ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  /** A statement the engine compiled from a stored value names that value: it is not the text of the call. */
  @Test
  void theRefusalOfAnotherStatementStaysConcealed() {
    final CommandParsingException nested = new CommandParsingException("Syntax error at line 1:9 - input 'MATCH (stored-secret-15765'");
    nested.setCompiledStatement("MATCH (stored-secret-15765 RETURN 1");

    final StatusRuntimeException status = GrpcErrorMapper.toStatusRuntimeException(nested, "ExecuteQuery", null, STATEMENT, true);

    assertThat(status.getStatus().getDescription()).isEqualTo("ExecuteQuery: " + ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  @Test
  void aCallWithNoStatementConceals() {
    final CommandParsingException refusal = new CommandParsingException("Syntax error");
    refusal.setCompiledStatement(STATEMENT);

    assertThat(GrpcErrorMapper.toStatusRuntimeException(refusal, "ExecuteQuery", null, null, true).getStatus().getDescription())
        .isEqualTo("ExecuteQuery: " + ArcadeDBServer.CONCEALED_ERROR_MESSAGE);
  }

  @Test
  void aRefusalIsNotConcealedOutsideProductionModeEither() {
    final CommandParsingException refusal = new CommandParsingException("Syntax error at line 1:9");
    refusal.setCompiledStatement(STATEMENT);

    assertThat(GrpcErrorMapper.toStatusRuntimeException(refusal, "ExecuteQuery", null, STATEMENT, false).getStatus().getDescription())
        .isEqualTo("ExecuteQuery: Syntax error at line 1:9");
  }
}
