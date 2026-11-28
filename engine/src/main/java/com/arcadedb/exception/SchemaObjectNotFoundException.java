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
package com.arcadedb.exception;

/**
 * An index or a constraint was asked to be dropped by a name nothing holds ({@code DROP INDEX x}, {@code DROP CONSTRAINT x}
 * without {@code IF EXISTS}, issue #13686). Still the {@link SchemaException} it was, so it stays {@link ErrorCategory#SCHEMA} on
 * every protocol; its own type so that Bolt can answer it as Neo4j does, with {@code Neo.DatabaseError.Schema.IndexDropFailed} or
 * {@code Neo.DatabaseError.Schema.ConstraintDropFailed}, the code client libraries catch as a {@code DatabaseError} to tell "it was
 * not there" from other failures (langchain-neo4j's {@code Neo4jVector} does).
 */
public class SchemaObjectNotFoundException extends SchemaException {

  /** The kind of schema object that was not found. */
  public enum Kind {
    INDEX, CONSTRAINT
  }

  private final Kind   kind;
  private final String name;

  public SchemaObjectNotFoundException(final Kind kind, final String name) {
    super((kind == Kind.INDEX ? "Index '" : "Constraint '") + name + "' does not exist");
    this.kind = kind;
    this.name = name;
  }

  public Kind getKind() {
    return kind;
  }

  /** The name the statement asked to drop. */
  public String getObjectName() {
    return name;
  }
}
