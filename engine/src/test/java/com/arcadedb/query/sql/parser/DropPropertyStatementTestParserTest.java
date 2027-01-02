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
package com.arcadedb.query.sql.parser;

import org.junit.jupiter.api.Test;

import static org.assertj.core.api.Assertions.assertThat;

class DropPropertyStatementTestParserTest extends AbstractParserTest {

  @Test
  void plain() {
    checkRightSyntax("DROP PROPERTY Foo.bar");
    checkRightSyntax("drop property Foo.bar");
    checkRightSyntax("drop property `Foo bar`.`bar baz`");

    final DropPropertyStatement withForce = (DropPropertyStatement) checkRightSyntax("drop property Foo.bar force");
    assertThat(withForce.force).isTrue();

    final DropPropertyStatement withForceUpper = (DropPropertyStatement) checkRightSyntax("drop property Foo.bar FORCE");
    assertThat(withForceUpper.force).isTrue();

    final DropPropertyStatement withoutForce = (DropPropertyStatement) checkRightSyntax("DROP PROPERTY Foo.bar");
    assertThat(withoutForce.force).isFalse();

    checkWrongSyntax("drop property foo");
    checkWrongSyntax("drop property foo.bar.baz");
    checkWrongSyntax("drop property foo.bar foo");
  }

  @Test
  void ifExists() {
    checkRightSyntax("DROP PROPERTY Foo.bar if exists");
    checkRightSyntax("DROP PROPERTY Foo.bar IF EXISTS");
    checkRightSyntax("DROP PROPERTY Foo.bar if exists force");
    checkRightSyntax("DROP PROPERTY Foo.bar SYNC");
    checkRightSyntax("DROP PROPERTY Foo.bar SYNC FORCE");
    checkRightSyntax("DROP PROPERTY Foo.bar FORCE SYNC");
    checkRightSyntax("DROP PROPERTY Foo.bar IF EXISTS SYNC FORCE");

    final DropPropertyStatement syncOnly = (DropPropertyStatement) checkRightSyntax("DROP PROPERTY Foo.bar SYNC");
    assertThat(syncOnly.sync).isTrue();
    assertThat(syncOnly.force).isFalse();

    final DropPropertyStatement syncForce = (DropPropertyStatement) checkRightSyntax("DROP PROPERTY Foo.bar SYNC FORCE");
    assertThat(syncForce.sync).isTrue();
    assertThat(syncForce.force).isTrue();
    assertThat(syncForce.toString()).isEqualTo("DROP PROPERTY Foo.bar SYNC FORCE");
    assertThat(syncForce.copy()).isEqualTo(syncForce);

    final DropPropertyStatement forceSync = (DropPropertyStatement) checkRightSyntax("DROP PROPERTY Foo.bar FORCE SYNC");
    assertThat(forceSync.sync).isTrue();
    assertThat(forceSync.force).isTrue();
    assertThat(forceSync.toString()).isEqualTo("DROP PROPERTY Foo.bar SYNC FORCE");
    assertThat(forceSync.copy()).isEqualTo(forceSync);

    checkWrongSyntax("DROP PROPERTY Foo.bar if");
    checkWrongSyntax("DROP PROPERTY Foo.bar if force");
    checkWrongSyntax("DROP PROPERTY Foo.bar SYNC SYNC");
    checkWrongSyntax("DROP PROPERTY Foo.bar FORCE FORCE");
  }
}
