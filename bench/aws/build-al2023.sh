#!/bin/bash
# Builds cambiumdb-demo and the two opt-in S3 test binaries for Amazon Linux 2023.
# Run inside an amazonlinux:2023 container with the repo mounted at /src and an
# output directory mounted at /out (see README.md).
set -euo pipefail

RUST_TOOLCHAIN=${RUST_TOOLCHAIN:-1.94.0}

dnf install -y gcc gcc-c++ make cmake perl git protobuf-compiler protobuf-devel >/dev/null
curl -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain "$RUST_TOOLCHAIN" >/dev/null
. "$HOME/.cargo/env"

export CARGO_TARGET_DIR=/tmp/tgt
cd /src

cargo build --release --locked -p cambiumdb-engine --bin cambiumdb-demo
cp "$CARGO_TARGET_DIR/release/cambiumdb-demo" /out/cambiumdb-demo

# Build one opt-in test binary and copy it to a fixed name. The path of a test
# binary carries a hash, so read it from cargo's JSON output.
copy_test() { # package, output name
  local pkg=$1 out=$2 exe
  exe=$(cargo test --release --locked -p "$pkg" --test s3_aws_test --no-run \
          --message-format=json |
        grep '"executable":"' |
        grep '"name":"s3_aws_test"' |
        tail -n 1 |
        sed 's/.*"executable":"\([^"]*\)".*/\1/')
  [ -n "$exe" ] && [ -f "$exe" ] || { echo "no test binary for $pkg" >&2; exit 1; }
  cp "$exe" "/out/$out"
}
copy_test cambiumdb-storage s3_aws_test_storage
copy_test cambiumdb-engine s3_aws_test_engine

chmod +x /out/cambiumdb-demo /out/s3_aws_test_storage /out/s3_aws_test_engine
ls -l /out
