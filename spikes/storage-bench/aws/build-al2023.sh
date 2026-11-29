set -e
dnf install -y gcc gcc-c++ make cmake perl-core tar gzip openssl-devel >/dev/null
curl -sSf https://sh.rustup.rs | sh -s -- -y --default-toolchain 1.94.0 >/dev/null
. $HOME/.cargo/env
cd /src && CARGO_TARGET_DIR=/tmp/tgt cargo build --release --locked 2>&1 | tail -5
cp /tmp/tgt/release/storage-bench /out/storage-bench
