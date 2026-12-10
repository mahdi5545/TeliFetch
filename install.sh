#!/usr/bin/env bash
set -Eeuo pipefail

ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)"
cd "$ROOT"

if [[ "$(uname -s)" != "Linux" ]]; then
    echo "TeliFetch 0.1.18 is packaged and documented for Linux." >&2
    echo "Other operating systems have not been validated by this release." >&2
    exit 1
fi

for tool in cargo rustc clang cmake cc; do
    if ! command -v "$tool" >/dev/null 2>&1; then
        echo "Missing build prerequisite: $tool" >&2
        echo "See README_FA.md for installation commands." >&2
        exit 1
    fi
done

rust_version="$(rustc --version | awk '{print $2}')"
if ! awk -v version="$rust_version" 'BEGIN { split(version, v, "."); exit !(v[1] > 1 || (v[1] == 1 && v[2] >= 89)) }'; then
    echo "Rust 1.89 or newer is required; found $rust_version." >&2
    exit 1
fi

if [[ ! -f Cargo.lock ]]; then
    echo "Generating Cargo.lock for this build..."
    cargo generate-lockfile
fi

echo "Running the test suite..."
cargo test --locked

echo "Building the optimized release binary..."
cargo build --release --locked

install_dir="${HOME}/.local/bin"
mkdir -p "$install_dir"
install -m 0755 "$ROOT/target/release/telifetch" "$install_dir/telifetch"

printf '\nTeliFetch was installed to: %s/telifetch\n' "$install_dir"
if [[ ":${PATH}:" != *":${install_dir}:"* ]]; then
    echo "The install directory is not currently in PATH."
    echo "For Fish, run: fish_add_path \"$install_dir\""
    echo "Or run the program directly: $install_dir/telifetch"
else
    echo "Run: telifetch"
fi

cat <<'NOTICE'

First run:
- If there is no saved TeliFetch session, the program asks the user to sign in.
- Without a local tdata copy, enter your own phone number, Telegram login code,
  and the two-step verification password if the account requires one.
- The session is stored in ~/.local/share/telifetch/session.sqlite.
  Never share that file or another person's Telegram tdata folder.
NOTICE
