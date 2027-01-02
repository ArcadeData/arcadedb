# Native Image (experimental)

ArcadeDB can be compiled into a native binary of the ArcadeDB server using
[GraalVM Native Image](https://www.graalvm.org/latest/reference-manual/native-image/). The native
binary starts in a fraction of a second and uses far less RAM than the equivalent JVM process,
which makes it attractive for containers, serverless-style deployments, and quick local testing.

This is an **experimental add-on**, built and published from a dedicated `native` Maven module and
a separate `-Pnative` profile / CI workflow. It does **not** replace the standard JVM distribution:
the JVM build remains the default, fully supported way to run ArcadeDB, carries the full module set
(including Gremlin), and is what every other doc on this site assumes. Reach for the native image
when fast startup and a small memory footprint matter more than having every module available, and
treat it as best-effort outside Linux.

## Prerequisites

- **GraalVM CE 25.0.2.** The build uses the GraalVM Native Image Community Edition builder pinned
  by CI to `jdk-25.0.2` via [`graalvm/setup-graalvm`](https://github.com/graalvm/setup-graalvm).
  Install it the easy way - it is a *mainline* release, so the OS packagers carry it:

  ```bash
  brew install --cask graalvm-community-jdk25     # macOS: 25.0.2
  ```

  `native/pom.xml` pins the GraalVM polyglot/Truffle artifacts (`graal-sdk`, `polyglot`,
  `js-language`, `truffle-*`, etc.) to the same `25.0.2` to match the builder exactly; a Truffle
  version skew between the builder and those artifacts fails the build at feature registration
  (`NoSuchMethodError: OptimizedTruffleRuntime.getLoopNodeFactory()`). That error names neither
  file, and two Dependabot bumps have shipped the skew, so
  `.github/scripts/check-native-graalvm-pin.py` enforces the equality in the always-on `lint` job.
  Move both sides in the same change, or neither.

  **Being on Maven Central does not make a version installable.** `25.0.3` and `25.0.4` publish
  the full set of `org.graalvm.*` artifacts but were never released as CE tarballs, so bumping
  `native/pom.xml` to either resolves cleanly and then leaves no builder to match, on any platform
  and through any setup-graalvm input. As of 2026-09-03 the CE distributions are:

  | Version | CE tarball | Maven artifacts | |
  |---|---|---|---|
  | 25.0.2 | `jdk-25.0.2` | yes | **pinned** |
  | 25.0.3 | none | yes | |
  | 25.0.4 | none | yes | |
  | 25.1.3 | `graal-25.1.3` | yes | intermediate |
  | 25.2.4 | `graal-25.2.4` | yes | intermediate, the previous pin |

  The workflow selects the builder with setup-graalvm's `java-version` input, which fetches a
  `jdk-<version>` release and so reaches mainline builds only - which is the point. The other
  input, `version`, looks up `graal-<version>` first and falls back to `jdk-<version>`, so it
  reaches the intermediate line too; the pin used it while it tracked 25.2.4. `version: "25.0.2"`
  would work here as well, and `java-version` is used to state the intent that the pin stays
  mainline.

  Any future pin must be a version whose tag parses as three-component semver. `graal-25.3.4.1` is
  reachable through **neither** input: node-semver rejects its four numeric components, so
  `findLatestGraalVMCEVersion` skips it as an "unexpected GraalVM CE release", finds no
  `jdk-25.3.4.1` either, and throws. It has been pinned here by mistake once already.

- **`JAVA_HOME` (and `GRAALVM_HOME`) must point at the GraalVM home itself.** The
  `native-maven-plugin` resolves the native-image builder from `JAVA_HOME`/`GRAALVM_HOME`, not by
  searching `PATH` for a `native-image` executable. A version-manager shim (jenv, sdkman shell
  shims, etc.) that only puts `native-image` on `PATH` is **not sufficient** - if `JAVA_HOME` still
  points at a different JDK, the plugin fails with `native-image is not installed in your
  JAVA_HOME`. Export both explicitly before building locally, e.g. on macOS:

  ```bash
  export JAVA_HOME=/path/to/graalvm-community-25.0.2/Contents/Home
  export GRAALVM_HOME=$JAVA_HOME
  ```

  `graalvm/setup-graalvm` sets both variables automatically in CI.
- **`musl-tools`/`musl-dev`** are only needed to build the fully-static `linux/amd64` binary that
  feeds the `scratch`-based Docker image (`-Dnative.static=true`, see
  [Static and mostly-static Linux builds](#static-and-mostly-static-linux-builds) below). A plain
  dynamic-linked build - which is what you get on macOS, Windows, and any Linux build that doesn't
  pass `-Dnative.static=true` - needs no musl toolchain at all.

## Building locally

```bash
./native/scripts/build-native.sh              # host binary, with preflight checks
./native/scripts/build-native.sh --smoke      # ... and run the smoke test against it
```

`native/scripts/build-native.sh` wraps the raw Maven command below with the three checks that turn
this build's cryptic failures into an immediate, named error: that `JAVA_HOME`/`GRAALVM_HOME`
really point at a GraalVM home with `bin/native-image`; that the builder is the version
`native/pom.xml` pins its Truffle artifacts to (the `getLoopNodeFactory()` skew below, which has
shipped to main twice); and, for a musl-static build, that the musl toolchain and its static
`libz.a` are in place before the link step rather than after several minutes of compilation. It
also picks the link mode CI uses for the host platform, and locates the produced binary the same
way the workflow does. Pass `--` to forward extra arguments to Maven, or use the raw command:

```bash
mvn -Pnative -pl native -am -DskipTests package
```

`native/pom.xml` binds the `native-maven-plugin`'s `compile-no-fork` goal to Maven's `package`
phase, so `package` is what actually invokes `native-image` and produces a binary.
`mvn -Pnative -pl native -am -DskipTests compile` only resolves and compiles the module (which has
no Java sources of its own) - the `package`-phase execution is never reached, so `compile` builds
nothing native and produces no binary. Use `compile` only as a fast dependency-resolution sanity
check (e.g. to confirm the module graph resolves before spending several minutes on an actual
build), never to validate that a native image builds successfully.

A successful build writes the executable to:

```
native/target/arcadedb-<version>-<os.detected.name>-<os.detected.arch>
```

using [os-maven-plugin](https://github.com/trustin/os-maven-plugin)'s detected OS/architecture
naming, e.g. `arcadedb-26.8.1-osx-aarch_64` on Apple Silicon or `arcadedb-26.8.1-linux-x86_64` on
Linux/amd64 (Windows appends `.exe`). Native Image cannot cross-compile: you get one binary for the
platform you build on, and building for another OS/architecture requires a runner or machine of
that platform (see [Target matrix](#target-matrix)).

### Static and mostly-static Linux builds

The two required Linux CI targets don't use a plain dynamic-linked build; they build binaries with
no (or almost no) runtime dependency on shared libraries, so they can run in a minimal container
base image with no libc/package manager of its own:

```bash
# linux/amd64: fully static, musl libc - runs on `FROM scratch`
mvn -Pnative -pl native -am -DskipTests -Dnative.static=true package

# linux/arm64: static except glibc itself - runs on a small glibc base (distroless)
mvn -Pnative -pl native -am -DskipTests -Dnative.mostlystatic=true package
```

`-Dnative.static=true` activates `native/pom.xml`'s `native-static` profile, which appends
`--static --libc=musl` to the native-image build args, producing a binary with **zero** dynamic
library dependencies (verifiable with `ldd` reporting "not a dynamic executable"). GraalVM Native
Image only supports `--static` against musl libc, not glibc - glibc's NSS mechanism requires
`dlopen` at runtime, which is incompatible with static linking.

Building `--static --libc=musl` requires a musl toolchain with a **musl-built static zlib** on its
library path (the JDK's zip/net code links `libz`), following GraalVM's own
["Static and Mostly-Static Images"](https://www.graalvm.org/latest/reference-manual/native-image/guides/build-static-executables/)
guide: install `musl-tools`/`musl-dev`, then build zlib from source with
`CC=<triplet>-linux-musl-gcc ./configure --static --includedir=/usr/include/<triplet>-linux-musl
--libdir=/usr/lib/<triplet>-linux-musl`. The include/lib directories matter: musl-gcc's generated
specs file restricts header/library search to that triplet-specific directory and does not fall
back to `/usr/include`/`/usr/lib`, so installing zlib to a plain `--prefix=/usr` leaves it invisible
to the musl toolchain and the native-image `-lz` link step fails. `.github/workflows/native-image.yml`'s
"Set up musl toolchain" step implements this end to end and only runs on the `linux/amd64` leg (see
below for why arm64 skips it).

**`linux/arm64` cannot use the same fully-static musl build.** GraalVM CE's `linux-aarch64` release
tarball ships `lib/static/linux-aarch64/glibc` but not `lib/static/linux-aarch64/musl` (the
`linux-amd64` tarball ships both), so `--static --libc=musl` fails at the link stage with "Missing
libraries: java, nio, net, zip" on arm64 regardless of how the musl toolchain is set up - a known,
long-standing GraalVM CE gap on aarch64 ([oracle/graal#4645](https://github.com/oracle/graal/issues/4645),
closed "not planned"). `-Dnative.mostlystatic=true` uses GraalVM's documented middle ground for this
case instead: `-H:+StaticExecutableWithDynamicLibC` links everything statically except glibc, which
stays dynamically loaded at runtime (matching glibc's own NSS/`dlopen` requirement). No musl
toolchain is needed for this build mode.

Neither of these flags affects Netty's DNS resolution: `io.netty.resolver.dns` is not on the
classpath of any module wired into `native/pom.xml` (the wire-protocol modules that do use Netty
only build server-side `Bootstrap`s to accept inbound connections, and `grpc-client`, the one module
that dials out, is not part of the native build). No `-Dio.netty.resolver.dns.*` runtime flag is
needed or recommended for this image.

## Feature set

Included and working in the native binary:

- SQL and OpenCypher query engines
- HTTP API and Studio
- Wire protocols: **PostgreSQL, Redis, MongoDB, Neo4j Bolt, gRPC**
- **GraalJS scripting** - embedded in the image and functional (see the
  [JS scripting caveat](#js-scripting-is-included-but-with-a-security-caveat) below for the one
  thing to be aware of)
- The `console` and `graphql` modules
- **Raft HA** (`arcadedb-ha-raft`): the same clustering as the JVM distribution, enabled the same way
  (`-Darcadedb.ha.enabled=true` and `-Darcadedb.ha.serverList=...`). `ha-smoke.sh` boots three native
  nodes, writes through the leader and reads the row back from every node
- **Metrics** (`arcadedb-metrics`): the Prometheus scrape endpoint (`/prometheus`, activated by naming
  `com.arcadedb.metrics.prometheus.PrometheusMetricsPlugin` in `arcadedb.server.plugins`) and OTLP metrics
  push (`-Darcadedb.serverMetrics.otlp.enabled=true`)
- **Tracing** (`arcadedb-tracing`): OpenTelemetry spans over OTLP, activated by
  `-Darcadedb.serverMetrics.tracing.enabled=true`

Deliberately excluded from the native build (`native/pom.xml`'s dependency list omits it):

- **Gremlin** (Apache TinkerPop) - not on the native module's classpath

If your deployment needs Gremlin, use the JVM distribution instead.

A plugin named in `arcadedb.server.plugins` that is not in the image is skipped without a log line, so a
setting that silently does nothing usually means the module is missing from the build, not that it is
misconfigured.

## Target matrix

`.github/workflows/native-image.yml` builds three targets. Native Image cannot cross-compile, so
each target is built on a runner of that same OS/architecture:

| Target | Runner | Status |
|---|---|---|
| linux/amd64 | `ubuntu-latest` | **Required** - fully static (musl) |
| linux/arm64 | `ubuntu-24.04-arm` | **Required** - mostly static (glibc) |
| windows/amd64 | `windows-latest` | Best-effort |

The two Linux targets are `required: true` in the CI matrix and gate the workflow; `windows/amd64` is
`required: false` (`continue-on-error`), so a failure there does not redden the run.

**macOS is a local build, not a CI target.** No free hosted runner can produce a macOS native image
here: GitHub retired the free `macos-13` (Intel) runner and the only remaining x64 macOS label
(`macos-15-intel`) is a paid "Larger Runners" tier not enabled here; and the free `macos-15` (arm64,
~7 GB RAM) cannot build this image without thrashing swap for 40+ minutes, because `native-image`
wants roughly 80% of system RAM and this build's image heap is ~630 MB. Build the macOS arm64 binary
locally instead - it is fast on a real Mac (`mvn -Pnative -pl native -am -DskipTests package`, a few
minutes). There is likewise no free Windows-on-ARM runner.

## Optimization level

The image is built at `-O3` (the `native.opt` property in `native/pom.xml`), which inlines more than
GraalVM's default `-O2`: faster code, a larger binary and a longer image build. The measurement is in
[#11070](https://github.com/ArcadeData/arcadedb/issues/11070). Build at the default level with
`-Dnative.opt=-O2`, or a smaller binary with `-Dnative.opt=-Os`.

## CPU requirements

`native-image` compiles for one CPU baseline, set with `-march`, and a binary only starts on a CPU
that has every feature of that baseline. `native/pom.xml` states the baseline explicitly through the
`native.march` property, which a profile sets per build architecture:

| Architecture | `-march` | Required CPU features | Excludes, for example |
|---|---|---|---|
| amd64 (Linux, Windows, macOS Intel) | `x86-64-v3` | AVX, AVX2, BMI1, BMI2, FMA, F16C, LZCNT, MOVBE | Intel before Haswell (2013), AMD before Excavator, Intel Atom/Celeron/Pentium parts without AVX, VMs whose CPU model hides AVX2 (QEMU's default `qemu64`, Proxmox's default `x86-64-v2-AES` and older `kvm64`) |
| arm64 (Linux, macOS Apple silicon) | `armv8-a` | ASIMD (the ARMv8.0 baseline) | None: runs on every 64-bit ARM core, including the Cortex-A53/A72 (Raspberry Pi 3/4) and Graviton1 |

`x86-64-v3` is GraalVM 25's own default on x64. On AArch64 the builder's default is `armv8.1-a` (CRC32 and LSE atomics), and `armv8-a`
is a deliberate choice below it, so that ARMv8.0 cores keep working. The native workflow checks both claims against the builder before it builds
(`.github/scripts/check-native-march-builder-default.py`, #11254). The published images
(`<version>-native-amd64` / `-native-arm64`) carry exactly these requirements. On a CPU below them
the binary exits immediately with:

```
The current machine does not support all of the following CPU features that are required by the image: [...].
Please rebuild the executable with an appropriate setting of the -march option.
```

To see whether a Linux amd64 host qualifies, `/lib64/ld-linux-x86-64.so.2 --help` lists
`x86-64-v3 (supported, searched)` on glibc 2.33+; otherwise check `/proc/cpuinfo` for the `avx2`,
`bmi2` and `fma` flags. In a VM, expose the host CPU (`-cpu host` in QEMU, CPU type `host` in
Proxmox) or a v3-capable model.

Release archives include a second linux/amd64 binary built with `-march=compatibility`:
`arcadedb-<version>-linux-x86_64-compat.tar.gz` (the default one is `...-linux-x86_64.tar.gz`). It
starts on any x86-64 CPU, including pre-Haswell hardware, QEMU's `qemu64` and Proxmox's
`x86-64-v2-AES` (#11253). It is an archive only: there is no `-native-compat-amd64` Docker image, and
the default images keep the baseline in the table above. To run it in a container, build the image
yourself with `./native/scripts/build-native-docker.sh --march compatibility`. The workflow builds
this leg on every published release, and on a manual dispatch that ticks `include_compat`; the
nightly does not build it.

The default baseline was kept, rather than lowered to `compatibility`, because what lowering it
costs is only partly measured. The one measurement (#11070: the embedded engine under Python-driven
point lookups, aggregation, Cypher and ingest, `x86-64-v3` against `compatibility`, both `-O2`) found
no gain from v3, a geometric mean of 0.996 on the warm figures. It did not exercise the Vector API
that JVector uses (see [JVector and SIMD](#jvector-and-simd)), the code most likely to depend on
AVX2, and it did not run the HTTP server. Until a vector-search run under `compatibility` shows the
same, the default stays at v3 and the compatible build is a separate download.

On an older CPU, use the compat archive above, the JVM image (`arcadedata/arcadedb:<version>`), whose JIT compiles for the
CPU it actually runs on, or build a native binary for a lower baseline by overriding the property:

```bash
# runs on any x86-64 / any ARMv8 CPU
./native/scripts/build-native.sh -- -Dnative.march=compatibility
./native/scripts/build-native-docker.sh --march compatibility
mvn -Pnative -pl native -am -DskipTests -Dnative.march=compatibility package

# amd64 only: SSE4.2 and POPCNT, no AVX
mvn -Pnative -pl native -am -DskipTests -Dnative.march=x86-64-v2 package
```

`native-image -march=list` prints every baseline the builder supports. A lower baseline gives up
the AVX2/FMA/BMI2 code the default amd64 build uses; what that costs has not been measured here.
Do not ship a binary built with `-march=native`: it targets the CPU of the machine that ran the build,
so a binary built on a CI runner requires whatever that runner had. The lint job's
`.github/scripts/check-native-march.py` fails on that, on `native/pom.xml` losing its `-march`, and
on this section naming a baseline other than the one the pom builds for. Each baseline is also
recorded in the pom as `native.march.expected.<arch>`; the lint fails when a profile resolves to a
different value, so raising a baseline (which drops CPUs) cannot happen without editing the record.

## Docker images

Only the two required Linux targets are packaged into Docker images, because only those two produce
binaries with no runtime dependency on the host's shared libraries - a prerequisite for a minimal,
mostly-empty container base image. The two targets use **different** container bases, because they
reach "no shared libraries needed" by different build modes (see
[Static and mostly-static Linux builds](#static-and-mostly-static-linux-builds) above):

| Arch | Build mode | Dockerfile | Base image |
|---|---|---|---|
| linux/amd64 | fully static (musl) | `native/src/main/docker/Dockerfile.native.scratch` | `FROM scratch` |
| linux/arm64 | mostly static (glibc) | `native/src/main/docker/Dockerfile.native.distroless` | `FROM gcr.io/distroless/base-debian12` |

Both Dockerfiles `COPY` in the binary, `config/` (staged from `package/src/main/config`), and expose
the same port/volume surface as the JVM image's Dockerfile, scoped to the modules the native build
actually bundles - notably **no port 8182** (Gremlin is excluded): `2480` (HTTP/Studio), `2434`
(Raft gRPC/replication), `5432` (Postgres), `6379` (Redis), `27017` (MongoDB), `7687` (Bolt),
and `50051` (gRPC). Volumes: `config`, `databases`, `backups`, `replication`, `log`.

Both images carry a static BusyBox (`/bin/sh`, `/bin/wget`, `ls`, `cat`, `tail`, `grep`, `ps`, `du`, `df`),
so a compose `CMD-SHELL` healthcheck works and `docker exec -it <container> /bin/sh` gets you a shell for
inspecting `databases/`, `log/` and `config/`:

```yaml
healthcheck:
  test: ["CMD-SHELL", "wget -qO- http://localhost:2480/api/v1/ready || exit 1"]
  interval: 10s
  timeout: 3s
  retries: 12
  start_period: 30s
```

The shell is a deliberate trade-off: a process that already has code execution inside the container
also gets `sh` and `wget`. The applet list is kept minimal, the image still runs as `1000:1000`, and
the shell is never the entrypoint.

The shell is not the entrypoint, though. A few things still differ from the JVM Docker image because the
entrypoint is the binary itself, with no wrapper script:

- **No settings-reading wrapper script.** The JVM image's `bin/server.sh` expands `$ARCADEDB_SETTINGS`
  (and `$JAVA_OPTS`) onto the java command line; these images do not run such a script, so
  both `ENTRYPOINT`s are exec-form arrays that invoke the binary directly. Extra `-D` flags must be
  passed as trailing arguments to `docker run` instead of via `-e ARCADEDB_SETTINGS=...` - see
  [Running the container](#running-the-container) below.
- **Same user as the JVM image.** Both native images run as UID/GID `1000:1000`, the UID/GID of the
  JVM image's `arcadedb` user, and every directory under `/home/arcadedb` (`config` included) is owned
  by `1000:1000`. A volume written by any of the three images can therefore be mounted by the others
  as a plain image swap. Neither base needs an `/etc/passwd` entry for it: `USER 1000:1000` is
  numeric, and `scratch` has no `/etc/passwd` at all. The arm64 image ran as distroless's `nonroot`
  (65532) before #10319, and the amd64 image as root: volumes written by those images need a
  one-time `chown -R 1000:1000` (see [Running the container](#running-the-container)).
- **CA trust bundle.** `scratch` has no trust store of any kind, which breaks outbound HTTPS (import,
  replication, MCP-client code paths) unless one is supplied; the scratch Dockerfile `COPY`s in a
  `ca-certificates.crt` bundle for that. The distroless base already bundles glibc, libssl, and a CA
  bundle, so no separate `COPY` is needed there. Either way, this is a partial fix: GraalVM Native
  Image bakes a snapshot of the *build machine's* JDK cacerts trust store into the image at build
  time by default, and copying in an OS-level CA bundle does not change the JVM's baked-in default
  trust anchors - it only supplies a trust store for code paths that read the OS bundle explicitly.

### Tags

Images are published as `arcadedata/arcadedb:<version>-native-amd64` and
`arcadedata/arcadedb:<version>-native-arm64` (per-arch), stitched into a combined
`arcadedata/arcadedb:<version>-native` multi-arch manifest via `docker buildx imagetools create`.
`<version>` is the plain Maven `project.version` with no `v` prefix (e.g. `26.8.1`), matching this
repository's release-tag convention.

Publishing only happens on a **published GitHub release**: `native-image.yml` has no `push:`
trigger, only `workflow_dispatch` and `release: [published]`, so an ordinary branch push never
reaches the Docker jobs. A manual `workflow_dispatch` run still builds and smoke-tests both images
(`--load` into the runner's local Docker daemon) without logging into Docker Hub or pushing anything,
so the Dockerfiles can be validated end to end from any branch without publishing under
`arcadedata/arcadedb`.

### Building the images locally

```bash
./native/scripts/build-native-docker.sh                    # host arch, build + e2e battery, no push
./native/scripts/build-native-docker.sh --no-e2e           # build the image only
./native/scripts/build-native-docker.sh --skip-binary-build  # iterate on the Dockerfiles only

# the Java e2e battery against any image, JVM or native
./mvnw install -DskipTests -pl e2e -am
./mvnw verify -Pintegration -pl e2e -Darcadedb.test.image=arcadedb:26.10.2-SNAPSHOT-native-arm64-local
```

`native/scripts/build-native-docker.sh` produces the same per-arch image the workflow publishes,
from your working tree, without a registry. It does in one pass what CI splits across the `build`
and `docker` jobs: build a throwaway builder image
(`native/src/main/docker/Dockerfile.native-builder`) carrying the pinned GraalVM CE builder and -
for amd64 - the musl toolchain with its musl-built static zlib; run the ordinary Maven native
build **inside** it with the repository bind-mounted, so the Linux binary lands in `native/target`
on the host; stage the build context the way the workflow's "Stage build context" step does; build
the runtime image with `buildx --load`; then run the Java e2e battery against it, as the workflow's
`docker` job does.

The container step is what makes this work on a machine that is not Linux at all. Native Image
cannot cross-compile, so a macOS host has no other way to produce the Linux binary these images
need. Both **runtime** Dockerfiles are used unmodified, so what you get is the shipped image
rather than a local approximation; only the builder image is local-only, and it is never published.

**Give Docker at least 12 GiB of memory** (Docker Desktop: Settings -> Resources -> Memory; CI's
Linux runners have 16 GiB). `native-image` sizes its build heap at ~80% of the memory it can see,
and inside a container that is the Docker VM's allocation, not the host's - so a 36 GiB Mac left on
Docker Desktop's 8 GiB default still fails, with a Java heap `OutOfMemoryError` about 21 minutes in,
once the whole Maven reactor has already built. This image embeds GraalJS, which is why it is so
hungry: `native-image.yml` had to move its macOS leg onto a paid larger runner for the same reason.
The script checks this up front rather than letting you discover it 21 minutes later;
`--builder-memory <size>` caps the builder heap explicitly, and `--allow-low-memory` skips the check.

The GraalVM download URL is resolved at build time from the `graal-<version>` release matching
`native/pom.xml`'s `native.graalvm.version`, so the builder cannot drift from the pin the way a
hardcoded URL would - see that property's comment for why that matters. The Maven repository and
the `./mvnw` distribution are cached in `~/.cache/arcadedb-native-m2` (override with
`ARCADEDB_NATIVE_M2`), so only the first run pays for populating them.

The default architecture is the host's. Building the other one needs `--allow-emulation` and runs
the entire native-image build under QEMU, which takes hours and often runs out of memory - that is
why CI's `docker` job gives each architecture its own native runner instead of one runner with
`buildx --platform`. The image is tagged `arcadedb:<version>-native-<arch>-local` by default, which
deliberately is not a publishable `arcadedata/arcadedb` name.

## Running the container

```bash
mkdir -p databases && sudo chown 1000:1000 databases   # only for a bind mount, see below
docker run --rm -p 2480:2480 -p 5432:5432 \
  -v "$(pwd)/databases:/home/arcadedb/databases" \
  -v arcadedb-config:/home/arcadedb/config \
  arcadedata/arcadedb:<version>-native \
  -Darcadedb.server.rootPassword=PlayWithData123!
```

- Both images (`linux/amd64` and `linux/arm64`) run as `1000:1000` by default, the same UID/GID as
  the JVM image, so no `--user` is needed. Anonymous and named volumes (`config`, `databases`,
  `backups`, `replication`, `log`) start owned by `1000:1000` and are writable out of the box.
- `--rm` deletes the container's anonymous volumes with it. The server writes the users, groups and
  API tokens created at runtime (`server-users.jsonl`, `server-groups.json`, `server-api-tokens.json`)
  to `config`, so the example mounts a **named volume** there: it survives `--rm` and, unlike a bind
  mount of an empty directory, is seeded with the image's default config files on first use.
  `backups`, `replication` and `log` stay anonymous in the example and are deleted with the
  container: mount a named volume on `backups` too if you take backups inside the container.
- A **bind mount** keeps the ownership of the host directory, so it must be writable by UID 1000
  (`chown 1000:1000` it, as above). This applies to every bind-mounted path, not only `databases`:
  a bind-mounted `config` or `log` the server cannot write fails the start with an
  `AccessDeniedException`.
- To run as another UID, pass `--user <uid>:<gid>` and give that UID ownership of every volume and
  bind mount the server writes - including `config` and `log`, which a fresh anonymous volume
  initializes as owned by `1000:1000`.
- **Upgrading from an image before #10319:** the arm64 image used to run as `nonroot` (65532) and
  the amd64 image as root, so volumes they wrote are owned by those UIDs. Re-own them once before
  starting the new image, e.g. `docker run --rm --user 0 -v <volume>:/data busybox chown -R 1000:1000 /data`
  for each volume. The same command is what makes those volumes usable by the JVM image.
- Map whichever wire-protocol ports you actually enabled in addition to `2480` - `5432` (Postgres),
  `6379` (Redis), `27017` (MongoDB), `7687` (Bolt), `50051` (gRPC).
- Both `ENTRYPOINT`s already bake in three runtime defaults ahead of any arguments you pass:
  `-Duser.home=/home/arcadedb` (UID 1000 has no `/etc/passwd` entry to look the home directory up
  from), `-Dorg.jline.terminal.dumb=true` (the server runs non-interactively in a container, so it avoids
  JLine's JNI-backed interactive terminal provider) and
  `-Djava.util.logging.config.file=/home/arcadedb/config/arcadedb-log.properties` (JUL logging
  configuration, matching the JVM image's setup).
- **Setting the root password:** because the entrypoint is the binary and not a shell script, the JVM image's
  `-e ARCADEDB_SETTINGS="-Darcadedb.server.rootPassword=..."` pattern does not work here - there is no
  wrapper script to expand `$ARCADEDB_SETTINGS` into the command line. Instead, pass `-Darcadedb.server.rootPassword=...`
  (and any other `-D` flags) as **trailing arguments** to `docker run`, as in the example above;
  Docker appends them after the `ENTRYPOINT` array, and the binary parses them exactly like JVM
  system properties.

## Memory and garbage collection

The binary uses GraalVM's Serial collector. Heap and collector options are runtime flags on the
binary's own command line, passed like the `-D` flags above (trailing arguments to `docker run`):

| Flag | Meaning |
|---|---|
| `-Xmx<size>` | Maximum heap. Default: 80% of the memory the process sees, so the container limit when there is one. |
| `-XX:MaximumYoungGenerationSizePercent=<n>` | Maximum size of the young generation as a percentage of the maximum heap. This image is built with 16. |
| `-XX:MaxNewSize=<size>` | Maximum size of the young generation in bytes. When set, the percentage is ignored. A value larger than `-Xmx` is refused at start. |
| `-XX:+PrintGC` | One log line per collection, on standard output. |
| `-XX:+VerboseGC` | With `-XX:+PrintGC`: also the sizes of eden, survivor, and old generation before and after each collection. |

GraalVM CE 25.0.x caps the young generation at one third of the maximum heap by default, which
leaves the old generation two thirds. This image sets the young generation to 16 percent of the
maximum heap, which leaves the old generation 84 percent: about 20.2 GiB of 24 GiB. The reason is a
10M x 96-d `LSM_VECTOR` build with 16 to 18 GiB of live data under a 24 GiB maximum heap (#12639):
it died with `heap address space is exhausted` with the default of GraalVM, and finished with
16 percent. That was one run of each, and why the smaller share avoids the error is not established.
The share scales with `-Xmx`. A larger percentage gives the young collections more room, a smaller
one gives the old generation more.

## Known limitations and caveats

### JS scripting is included, but with a security caveat

GraalJS is embedded in the native binary and works correctly - there is no fallback error and no
missing language. It runs through the SVM-integrated Truffle runtime built into the image, not the
plain HotSpot Truffle runtime the JVM build uses.

Getting there required relaxing a Truffle safety check. By default, `native-image` refuses to embed
Truffle languages whose builtins reach call targets Truffle's partial-evaluation blocklist considers
unsafe to compile ahead of time. Six GraalJS builtins - `Atomics.*` and `TypedArray.prototype.set` -
reach `java.lang.invoke.MethodHandle.linkToStatic`, which trips that blocklist and aborts the build.
`native/pom.xml` passes `-H:-TruffleCheckBlockListMethods -H:-TruffleCheckBlackListedMethods` to let
the build proceed with JS embedded, at the cost of those specific builtins being unverified under
Truffle's own soundness check once their call targets get hot enough to runtime-compile.

This is a real, reachable residual risk, not a theoretical one. `GraalPolyglotEngine`'s sandboxing
(deny `Class`/`ClassLoader`/reflection, `IOAccess.NONE`, `allowNativeAccess(false)`,
`allowCreateProcess(false)`, `allowEnvironmentAccess(NONE)`, `allowCreateThread(false)`,
`allowPolyglotAccess(NONE)`) restricts Java/host interop, not the JS language surface - `Atomics`,
`SharedArrayBuffer`, and `TypedArray.prototype.set` are standard ECMAScript globals, so none of that
sandboxing touches them. Testing directly against the native binary confirmed all of them are
reachable through an ordinary `{"language":"js", ...}` command:

| Script | Result |
|---|---|
| `typeof Atomics` | `"object"` |
| `var a = new Int32Array(4); Atomics.add(a, 0, 5); a[0]` | `5` |
| `var b = new Uint8Array(4); b.set([1,2,3],0); b[1]` | `2` |
| `typeof SharedArrayBuffer` | `"function"` |
| `var sab = new SharedArrayBuffer(16); var ia = new Int32Array(sab); Atomics.store(ia, 0, 99); Atomics.load(ia, 0)` | `99` |
| `Atomics.wait(...)` | `TypeError: Unsupported operation` (blocked cleanly by `allowCreateThread(false)`; the server stayed up) |

So: any authenticated caller with query/command permissions can reach `Atomics.add`/`store`/`load`,
`SharedArrayBuffer` construction, and `TypedArray.prototype.set` through a plain
`{"language":"js"}` command or a polyglot SQL function. `Atomics.wait` is the one operation that is
not reachable in practice, because it requires real thread blocking that `allowCreateThread(false)`
denies. Functional testing here did not turn up a crash or unsound result from the other builtins,
but a functional smoke test cannot validate Truffle's own soundness concern under sustained or
adversarial load once those call targets get hot enough for runtime compilation. This is documented
here as an accepted, non-blocking risk for this experimental add-on, not something the JS regression
gate in `native/src/test/scripts/exercise.sh` can detect.

**The native image is NOT production-hardened for multi-tenant or untrusted JS.** Because any
authenticated caller can reach the relaxed-blocklist builtins above, do not expose the native
build's `{"language":"js"}` surface to untrusted callers in a shared/multi-tenant deployment until
this is hardened. Hardening options for a future non-experimental promotion: make GraalJS an opt-in
piece of the native build (excluded by default, enabled by a build flag) so an operator who does not
need JS carries neither the unverified AOT paths nor the extra image size, and/or pin the
native-image builder to a Truffle version that keeps the blocklist enforced.

### Binary size

The native binary is currently large - around 907 MiB for macOS arm64 (it was around 732 MiB before
Raft HA, metrics and tracing joined the image, #9407) - mostly because `native/pom.xml` passes
`-H:IncludeResources=.*` to the build, which embeds every classpath resource (Studio's web assets,
config templates, Lucene codec files, etc.) into the image. This is deliberately broad for
correctness first; tightening `-H:IncludeResources` to the specific resource patterns each embedded
module actually needs at runtime is a known follow-up, not something this experimental add-on has
done yet.

### Builder memory

`native-image` sizes its own heap from the memory it can see. Measured on macOS arm64 with Raft HA,
metrics and tracing in the image (#9407): a 9 GB builder heap ran out of memory ("Terminating due to
java.lang.OutOfMemoryError: Java heap space"), a 12 GB heap built it with a peak RSS of 13.6 GB (a
quarter of the time spent in GC), and a 24 GB heap peaked at 11.6 GB. The default can pick far too little
when other processes hold memory (one run chose 8.16 GB from "available memory" and failed). Pin it
with `NATIVE_IMAGE_OPTIONS="-J-Xmx24g"` when building locally. The Docker build script now requires a
Docker VM of about 16 GiB (the check enforces 15 GiB, because Docker reports slightly less than it
allots).

### What CI verifies

The packaged image is held to the same Java e2e battery as the JVM image (`e2e` module,
Testcontainers; see "The e2e battery" below). On top of that the bare binaries are smoke-tested:
the single-node smoke (`smoke.sh`/`exercise.sh`, including Prometheus, OTLP metrics and tracing)
and the three-node HA smoke run on the two required Linux legs; macOS and Windows run the base smoke only. The tracing and OTLP
metrics checks assert both that the plugin started (its SDK was built) and that an export reached a
collector: `smoke.sh` starts `otlp_sink.py`, a stdlib-only stand-in collector (OTLP/HTTP protobuf for
metrics, a minimal cleartext HTTP/2 gRPC endpoint for traces), points both exporters at it with a 2 s
metrics push interval (`arcadedb.serverMetrics.otlp.step`), and `exercise.sh` waits for a metrics push
and a span batch carrying the `service.name` resource attribute. `trace.sh` runs the same sink in its
first phase, so the exporters' run-time metadata is recorded too.

### The e2e battery

`e2e` (run with `-Pintegration`) starts one container for all its tests. The image is the only
parameter: `-Darcadedb.test.image=<name:tag>`, else the `ARCADEDB_DOCKER_IMAGE` environment variable
(what CI and the other e2e suites already use), else `arcadedata/arcadedb:latest`. The server is
configured through environment variables named after the settings (`arcadedb.server.rootPassword`,
`arcadedb.server.plugins`, ...), which `GlobalConfiguration` reads in both images; `JAVA_OPTS` would
not reach the native binary, whose entrypoint is the binary itself with no shell script around it.

A tag containing `-native` (or `-Darcadedb.test.native=true`) marks the image as native: Gremlin is
not bundled there, so the Gremlin tests are skipped and the Gremlin plugin is not configured, and
`ThaiAnalyzer` is skipped (see above). Everything else runs unchanged on both images, including the
native-specific regressions of #9495 (`SqlStatementsIT`, `FullTextIT` over every bundled analyzer),
and the battery ends with `ServerLogIT`, which fails on a `ClassNotFoundException`,
`MissingReflectionRegistrationError` or log-handler failure anywhere in the server log.

The bare-binary smoke scripts stay for what a container cannot cover: the macOS and Windows
binaries, the OTLP exporters (`smoke.sh`'s stand-in collector) and the Raft cluster (`ha-smoke.sh`).

### JVector and SIMD

The build passes `--add-modules=jdk.incubator.vector` so the JDK's Vector API module is available in the image, but native-image does not
compile its calls to SIMD instructions, and they end up slower than plain Java. JVector's scalar provider runs instead (#10072).
native-image does not vectorize a plain Java loop either, so the three distances every graph build and every search consist of (dot product,
cosine, and squared Euclidean distance) are written in C: `native/src/main/resources/com/arcadedb/nativeimage/vector-kernels.c`.

`VectorKernelsFeature` compiles that file while the image is built, with the C compiler native-image links with, for the `-march` of the
image, and links it into the executable. There is no library to ship or to load, so it also works in the fully static `linux/amd64`
executable, which cannot load one. `VectorKernelsSubstitution` puts the C functions in the place of JVector's scalar ones. The other methods
of JVector's scalar provider are unchanged, and so is the JVM distribution.

The distances were checked for `x86-64-v3`, `x86-64-v2`, and `compatibility` on x86-64 and for `armv8-a` on ARM64, with GCC, Apple's Clang,
and Microsoft's compiler. The flags for `x86-64-v4` (AVX-512) are there, but nothing was run with them.

The feature uses classes of the image builder that are not public API (checked with GraalVM 25.0.2), so a new GraalVM version has to be
checked against it: the build fails if one of them moved. When native-image compiles the Vector API to SIMD instructions, all of this can go.

### CA trust nuance

See [CA trust bundle](#docker-images) above: GraalVM Native Image bakes a snapshot of the build
machine's JDK cacerts trust store into the image at build time, and neither Dockerfile's CA bundle
changes that baked-in default - it only supplies an OS-level trust store for code paths that read it
explicitly.

### Postgres wire protocol: verified in CI, not on every dev machine

The Postgres-wire smoke check in `native/src/test/scripts/exercise.sh` needs a `psql` client to run
as a hard assertion. CI installs `postgresql-client` on the `linux/amd64` leg specifically for this,
so a real Postgres-wire round trip against the native binary is verified there. It has not been
verified against a macOS development machine that lacks `psql` - on such a machine the check
WARN-skips instead of failing, so a missing local `psql` will not block a local build.

## Building the reachability metadata

The build's `native-maven-plugin` configuration enables GraalVM's
[reachability metadata repository](https://github.com/oracle/graalvm-reachability-metadata) (Netty,
gRPC, Undertow, Jackson, HdrHistogram, Apache HttpClient) alongside a hand-generated
`reachability-metadata.json` produced by running the assembled JVM server under the native-image
tracing agent (`native/src/test/scripts/trace.sh`) while exercising the smoke-test surface. The
script has two phases: one server driven by `exercise.sh` (SQL, Cypher, JS, every wire protocol,
Prometheus, OTLP metrics, tracing), then a three-node Raft cluster driven by `ha-smoke.sh`. The
second phase is not optional: Ratis only reaches most of its reflective code (the leader's log
appenders, the follower apply path) once there are peers, and a single node never exercises it. The
agent holds an exclusive lock on its output directory, so each cluster node writes its own and
`native-image-configure` folds them into the committed file. Regenerate it with `trace.sh` if you
add a code path that reflects, serializes, or loads resources in a way the current metadata doesn't
cover; the script needs GraalVM's own `java` (point `JAVA_HOME` at it, same requirement as above)
because it launches the server with `-agentlib:native-image-agent`.

One part is hand-curated because the agent cannot record it. Ratis ships a relocated copy of Netty
(`org.apache.ratis.thirdparty.io.netty`), and Netty's `PlatformDependent0` reads a handful of JDK
internals through `Unsafe` (`java.nio.Bits.UNALIGNED`, `java.nio.Buffer.address`,
`sun.misc.Unsafe.theUnsafe`, `sun.nio.ch.SelectorImpl`'s key sets and similar). The agent does not
log `Unsafe` field-offset lookups, and the reachability metadata repository registers those entries
only under a `typeReached` condition on the unshaded `io.netty` class, which the relocated copy never
satisfies. They are therefore listed unconditionally in `reachability-metadata.json`. Regenerating
with `trace.sh` keeps them, because both phases merge into the existing file rather than replacing it.
Without them the Raft server fails to start with a `MissingReflectionRegistrationError` on the first
of them it touches, and the node exits, which `ha-smoke.sh` reports as a node that exited early.

Two more groups are listed in full rather than as far as a trace happened to reach them (#9495), and
`NativeImageReflectionMetadataTest` (engine module) fails on the JVM when one of them is missing:

- every SQL function and method the engine registers by class, since each call creates it through
  its no-arg constructor (`cchShortestPath()` was missing and failed only in the native binary);
- every Lucene analyzer and token attribute with a public no-arg constructor. A full-text index
  creates its analyzer from the class name in its metadata and Lucene creates its token attributes
  through a reflective factory, and the metadata repository has no entries for the Lucene version
  ArcadeDB ships, so without them no `FULL_TEXT` index could be created. A Lucene upgrade that adds
  an analyzer turns that test red until the entry is added;
- the methods the Snowball stemmers' `Among` tables name (`FinnishStemmer`, `HindiStemmer`,
  `IndonesianStemmer`): they are looked up with `MethodHandles.findVirtual` in the stemmer's static
  initializer, so a missing one makes the whole class fail to load.
- every public static method of `java.lang.Math`: the `math_*` SQL functions (`math_abs`, `math_max`,
  ...) call them through `Method.invoke`, which the image refuses with a
  `MissingReflectionRegistrationError` for an unregistered method.

One analyzer still does not work in the native binary: `org.apache.lucene.analysis.th.ThaiAnalyzer`
fails with "This JRE does not have support for Thai segmentation", because the JDK's dictionary-based
Thai `BreakIterator` is not available in the image (`-H:IncludeLocales=th` plus the `jdk.localedata`
dictionary resource were tried and are not enough). The other 44 analyzers with a public no-arg
constructor were verified against the binary.

ArcadeDB's own code must not instantiate classes reflectively where a plain `new` will do: the SQL
AST `copy()` methods used `getClass().getConstructor()`, which made every `UPDATE`/`DELETE` fail in
the native binary while passing on the JVM (#9495). `StatementRenderingTest.ReflectionFreeCopy` refuses that
pattern in the SQL parser sources.
