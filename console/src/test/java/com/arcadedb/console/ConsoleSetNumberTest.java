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
package com.arcadedb.console;

import com.arcadedb.GlobalConfiguration;
import com.arcadedb.server.TestServerHelper;
import com.arcadedb.utility.FileUtils;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/**
 * The numeric SET values: one that cannot be used is refused with a message naming the setting and the value, and leaves the setting
 * as it was. A negative {@code maxwidth} used to be stored, and then every result failed with a NegativeArraySizeException while its rows
 * were laid out.
 */
class ConsoleSetNumberTest {
  private Console console;

  @BeforeAll
  static void eliminateTerminalThreads() {
    System.setProperty("org.jline.terminal.dumb", "true");
    System.setProperty("jline.terminal.type", "none");
  }

  @BeforeEach
  void populate() throws IOException {
    FileUtils.deleteRecursively(new File("./target/databases"));
    GlobalConfiguration.SERVER_ROOT_PATH.setValue("./target");
    console = new Console();
    assertThat(console.parse("create database console; close")).isTrue();
    assertThat(console.parse("connect console")).isTrue();
  }

  @AfterEach
  void drop() throws IOException {
    try {
      assertThat(console.parse("close; drop database console", false)).isTrue();
    } finally {
      console.close();
    }
    TestServerHelper.checkActiveDatabases();
    GlobalConfiguration.resetAll();
  }

  @Test
  void aWidthBelowOneIsRefusedAndTheWidthIsKept() throws Exception {
    assertThat(console.parse("set maxwidth = 80")).isTrue();
    for (final String width : new String[] { "-3", "0" })
      assertThatThrownBy(() -> console.parse("set maxwidth = " + width)).isInstanceOf(ConsoleException.class)
          .hasMessageContaining("maxwidth").hasMessageContaining("at least 1");

    final StringBuilder buffer = new StringBuilder();
    console.setOutput(buffer::append);
    assertThat(console.parse("select 'a value' as name")).isTrue();
    assertThat(buffer.toString()).contains("a value").doesNotContain("NegativeArraySizeException").doesNotContain("Error on loading record");
  }

  @Test
  void aValueThatIsNotAnIntegerNamesTheSettingAndTheValue() {
    for (final String setting : new String[] { "limit", "maxwidth", "maxmultivalueentries", "verbose", "transactionbatchsize" })
      assertThatThrownBy(() -> console.parse("set " + setting + " = abc")).isInstanceOf(ConsoleException.class)
          .hasMessageContaining(setting).hasMessageContaining("'abc'");
  }
}
