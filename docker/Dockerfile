# Test image: stock Ubuntu + one pinned Arrow GLib release from Apache's APT
# repository + Nim. Nothing project-specific is baked in; the sources are
# mounted read-only at run time (see docker/run-tests.sh and `just docker-test`).
#
#   docker build -t narrow-test:arrow-24.0.0 --build-arg ARROW_VERSION=24.0.0 docker
#   docker run --rm --cap-add=SYS_PTRACE -v "$PWD:/src/narrow:ro" narrow-test:arrow-24.0.0

ARG UBUNTU_VERSION=24.04
FROM ubuntu:${UBUNTU_VERSION}

ARG ARROW_VERSION=26.0.1
ARG NIM_VERSION=2.4.4
ARG JUST_VERSION=1.60.0
ARG JUST_SHA256=c8f0c3c43a4ad4061857a491dce23427f2828f24cff2ebb6dd8d8024ba79a131

ENV DEBIAN_FRONTEND=noninteractive \
    LANG=C.UTF-8

RUN apt-get update \
 && apt-get install -y --no-install-recommends \
      ca-certificates curl git gnupg lsb-release xz-utils unzip \
      gcc g++ clang libclang-rt-18-dev llvm-18 pkg-config \
 && rm -rf /var/lib/apt/lists/*

# Apache Arrow's APT repository. The pin makes apt install exactly
# ARROW_VERSION for every Arrow/Parquet package, dependencies included,
# instead of the newest release in the repository.
RUN curl -fsSLo /tmp/apache-arrow-apt-source.deb \
      "https://packages.apache.org/artifactory/arrow/ubuntu/apache-arrow-apt-source-latest-$(lsb_release -cs).deb" \
 && apt-get install -y --no-install-recommends /tmp/apache-arrow-apt-source.deb \
 && rm /tmp/apache-arrow-apt-source.deb \
 && printf 'Package: *arrow* *parquet*\nPin: version %s-*\nPin-Priority: 1001\n' \
      "${ARROW_VERSION}" > /etc/apt/preferences.d/apache-arrow \
 && apt-get update \
 && apt-get install -y --no-install-recommends \
      libarrow-glib-dev libarrow-dataset-glib-dev libparquet-glib-dev \
 && rm -rf /var/lib/apt/lists/* \
 && test "$(pkg-config --modversion arrow-glib)" = "${ARROW_VERSION}"

# Nim, from the official binary release, checked against its published digest.
RUN cd /tmp \
 && curl -fsSLO "https://nim-lang.org/download/nim-${NIM_VERSION}-linux_x64.tar.xz" \
 && curl -fsSL "https://nim-lang.org/download/nim-${NIM_VERSION}-linux_x64.tar.xz.sha256" | sha256sum -c - \
 && tar -xJf "nim-${NIM_VERSION}-linux_x64.tar.xz" -C /opt \
 && rm "nim-${NIM_VERSION}-linux_x64.tar.xz"
ENV PATH=/opt/nim-${NIM_VERSION}/bin:/root/.nimble/bin:${PATH}

# just, which the test recipes run under.
RUN cd /tmp \
 && curl -fsSLO "https://github.com/casey/just/releases/download/${JUST_VERSION}/just-${JUST_VERSION}-x86_64-unknown-linux-musl.tar.gz" \
 && echo "${JUST_SHA256}  just-${JUST_VERSION}-x86_64-unknown-linux-musl.tar.gz" | sha256sum -c - \
 && tar -xzf "just-${JUST_VERSION}-x86_64-unknown-linux-musl.tar.gz" -C /usr/local/bin just \
 && rm "just-${JUST_VERSION}-x86_64-unknown-linux-musl.tar.gz"

COPY run-tests.sh /usr/local/bin/run-tests
ENTRYPOINT ["run-tests"]
