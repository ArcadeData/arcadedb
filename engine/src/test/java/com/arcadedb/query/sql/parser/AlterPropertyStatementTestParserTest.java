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

class AlterPropertyStatementTestParserTest extends AbstractParserTest {

  @Test
  void plain() {
    checkRightSyntax("ALTER PROPERTY Foo.foo NAME Bar");
    checkRightSyntax("alter property Foo.foo NAME Bar");
    checkRightSyntax("ALTER PROPERTY Foo.foo NAME Bar SYNC");
    checkRightSyntax("alter property Foo.foo name `bar baz` sync");

    final AlterPropertyStatement stmt = (AlterPropertyStatement) checkRightSyntax("ALTER PROPERTY Foo.foo NAME Bar SYNC");
    assertThat(stmt.toString()).isEqualTo("ALTER PROPERTY Foo.foo name Bar SYNC");
    assertThat(stmt.copy()).isEqualTo(stmt);

    checkWrongSyntax("ALTER PROPERTY Foo.foo RENAME Bar SYNC");
  }
}
