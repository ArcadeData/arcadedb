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
package com.arcadedb.nativeimage;

import com.oracle.svm.hosted.FeatureImpl.BeforeImageWriteAccessImpl;
import com.oracle.svm.hosted.NativeImageOptions;
import com.oracle.svm.hosted.c.codegen.CCompilerInvoker;
import org.graalvm.nativeimage.ImageSingletons;
import org.graalvm.nativeimage.Platform;
import org.graalvm.nativeimage.hosted.Feature;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;

/**
 * Compiles {@code vector-kernels.c} with the C compiler that native-image links with, for the {@code -march} of the image, and links it into
 * the executable. A native image compiles neither the Vector API to SIMD instructions (#10072) nor a plain Java loop, so without this every
 * distance is computed one number at a time. Nothing is loaded at run time: a statically linked executable cannot.
 */
public final class VectorKernelsFeature implements Feature {
  private static final String SOURCE = "vector-kernels.c";

  private List<Path> objects;

  @Override
  public String getDescription() {
    return "Links the vector distances, compiled from C for the image's -march";
  }

  /** Compiled here and not when it is linked: a compiler that fails says so before the analysis, not after the whole build. */
  @Override
  public void beforeAnalysis(final BeforeAnalysisAccess access) {
    try {
      objects = compile(ImageSingletons.lookup(CCompilerInvoker.class));
    } catch (final IOException e) {
      throw new IllegalStateException("Cannot compile " + SOURCE, e);
    } catch (final InterruptedException e) {
      Thread.currentThread().interrupt();
      throw new IllegalStateException("Interrupted while compiling " + SOURCE, e);
    }
  }

  @Override
  public void beforeImageWrite(final BeforeImageWriteAccess access) {
    ((BeforeImageWriteAccessImpl) access).registerLinkerInvocationTransformer(linker -> {
      objects.forEach(linker::addInputFile);
      return linker;
    });
  }

  private static List<Path> compile(final CCompilerInvoker invoker) throws IOException, InterruptedException {
    final boolean windows = Platform.includedIn(Platform.WINDOWS.class);
    final Path source = invoker.tempDirectory.resolve(SOURCE);
    try (final InputStream in = VectorKernelsFeature.class.getResourceAsStream(SOURCE)) {
      if (in == null)
        throw new IOException("the file is not next to " + VectorKernelsFeature.class.getName() + " on the class path");
      Files.copy(in, source);
    }
    final String march = NativeImageOptions.MicroArchitecture.getValue();
    // Keep the direct call on v3. It already has AVX2, and dispatch can cost more than it saves for short vectors.
    // GCC before 8 lacks -mprefer-vector-width. Unknown toolchains keep the single target too.
    final var compiler = invoker.compilerInfo;
    final boolean multiTarget = windows || ("gcc".equals(compiler.shortName) || "clang".equals(compiler.shortName))
        && compiler.versionMajor >= 8;
    if (Platform.includedIn(Platform.AMD64.class) && "compatibility".equals(march) && multiTarget)
      return List.of(compile(invoker, source, windows, march, "DISPATCH"),
          compile(invoker, source, windows, "x86-64-v3", "AVX2"),
          compile(invoker, source, windows, "x86-64-v4", "AVX512"));
    return List.of(compile(invoker, source, windows, march, ""));
  }

  private static Path compile(final CCompilerInvoker invoker, final Path source, final boolean windows, final String march,
      final String variant) throws IOException, InterruptedException {
    final Path object = invoker.tempDirectory.resolve("vector-kernels" + variant + (windows ? ".obj" : ".o"));

    final List<String> options = new ArrayList<>();
    if (windows) {
      // /Zl: the object names no C runtime of its own, the linker takes the one of the image
      options.addAll(List.of("/nologo", "/c", "/O2", "/fp:fast", "/Zl", "/Fo" + object));
      switch (march == null ? "" : march) {
      case "x86-64-v3", "haswell", "skylake" -> options.add("/arch:AVX2");
      case "x86-64-v4", "skylake-avx512" -> options.add("/arch:AVX512");
      default -> {
        // what every x86-64 CPU has
      }
      }
    } else {
      options.addAll(List.of("-c", "-std=c99", "-O3", "-ffp-contract=fast", "-fPIC", "-o", object.toString()));
      // GCC knows the names of the levels only since version 11, so they are given as what these loops use of them
      final List<String> features = switch (march == null ? "" : march) {
        case "x86-64-v2" -> List.of("-msse4.2");
        case "x86-64-v3" -> List.of("-mavx2", "-mfma");
        case "x86-64-v4" -> List.of("-mavx512f", "-mavx512bw", "-mavx512dq", "-mavx512vl", "-mfma");
        default -> List.of();
      };
      final String oldest = Platform.includedIn(Platform.AMD64.class) ? "x86-64" : "armv8-a";
      // always named: a compiler can be set up to build for a newer CPU by itself. "compatibility" can have features behind it ("+lse")
      options.add("-march=" + (march == null || !features.isEmpty() || "x86-64-v1".equals(march) ? oldest
          : march.replace(NativeImageOptions.MICRO_ARCHITECTURE_COMPATIBILITY, oldest)));
      options.addAll(features);
    }

    if (!variant.isEmpty())
      options.add((windows ? "/D" : "-D") + "ARCADEDB_" + variant);
    if (!windows && "AVX512".equals(variant))
      options.add("-mprefer-vector-width=512");

    final Process compiler = new ProcessBuilder(invoker.createCompilerCommand(options, null, source)).redirectErrorStream(true).start();
    final String output = new String(compiler.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (compiler.waitFor() != 0)
      throw new IOException("the C compiler failed on " + SOURCE + ": " + output);
    return object;
  }
}
