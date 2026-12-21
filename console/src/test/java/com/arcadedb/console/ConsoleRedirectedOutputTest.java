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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * The console run with its standard output redirected to a file, which is what a pipe, a CI log or {@code console.sh -b ... > out.txt}
 * is: the whole output of the script must arrive, up to and including the end of the last command.
 * <p>
 * The terminal the console writes to is not a real one in that case, and the native JLine provider builds it on a
 * pseudo-terminal whose output a background thread copies to {@code System.out}. Closing the terminal at exit stopped that
 * thread before it had copied everything, so the last commands' output was cut off in the middle of a line.
 */
class ConsoleRedirectedOutputTest {
  @TempDir
  Path temp;

  @Test
  void theOutputOfTheLastCommandIsComplete() throws Exception {
    final File out = temp.resolve("out.txt").toFile();

    final List<String> command = new ArrayList<>();
    command.add(System.getProperty("java.home") + File.separator + "bin" + File.separator + "java");
    command.add("-Xmx256m");
    command.add("-Darcadedb.server.rootPath=" + temp);
    command.add("-Darcadedb.server.databaseDirectory=" + temp.resolve("databases"));
    command.add("-cp");
    command.add(System.getProperty("java.class.path"));
    command.add("com.arcadedb.console.Console");
    command.add("-b");
    command.add("create database redirected");
    command.add("create document type Doc");
    command.add("insert into Doc set name = 'first'");
    command.add("select 'the output of the last command' as marker");

    final Process process = new ProcessBuilder(command).redirectErrorStream(true).redirectOutput(out).start();
    try {
      assertThat(process.waitFor(120, TimeUnit.SECONDS)).isTrue();
      assertThat(process.exitValue()).isZero();
    } finally {
      // A CHILD THAT DID NOT END IN TIME MUST NOT OUTLIVE THE TEST: IT WOULD KEEP THE DATABASE FILES OF THE TEMP DIRECTORY OPEN
      process.destroyForcibly();
    }

    final String text = Files.readString(out.toPath());

    // THE LAST STATEMENT PRINTS ITS ROW AND THEN THE ELAPSED TIME, AND THE BATCH ENDS WITH THE ECHO OF THE exit COMMAND
    assertThat(text).containsPattern("(?s)\\|marker\\|the output of the last command\\|.*Command executed in \\d+ms");
    assertThat(text.stripTrailing()).endsWith("{redirected}> exit");
  }
}
