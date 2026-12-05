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
package com.arcadedb.server;

import com.arcadedb.GlobalConfiguration;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.nio.file.Files;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** A file in the database directory with the name of the database to create is a conflict (409), not an internal error (500). */
class CreateDatabaseOverAFileIT extends BaseGraphServerTest {
  @Test
  void createDatabaseNamedLikeAFileIsAConflict() throws Exception {
    final File file = new File(getServer(0).getConfiguration().getValueAsString(GlobalConfiguration.SERVER_DATABASE_DIRECTORY), "foreign.txt");
    Files.writeString(file.toPath(), "not a database");
    try {
      assertThatThrownBy(() -> new ServerControlPlane(getServer(0)).createDatabase("foreign.txt"))
          .isInstanceOf(DatabaseAlreadyExistsException.class).hasMessageContaining("foreign.txt");
      assertThat(file).as("the file is left alone").hasContent("not a database");
    } finally {
      Files.deleteIfExists(file.toPath());
    }
  }
}
