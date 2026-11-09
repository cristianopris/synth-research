#!/bin/sh
set -eu

project_root=$(CDPATH= cd -- "$(dirname -- "$0")/.." && pwd)
cd "$project_root"
if [ -f .env ]; then
    set -a
    . ./.env
    set +a
fi
export DATABASE_URL="${DATABASE_URL:-postgresql://synth:synth@127.0.0.1:${PGPORT:-55432}/synth_social}"

if command -v cargo >/dev/null 2>&1; then
    cargo_bin=$(command -v cargo)
elif [ -x "$HOME/.cargo/bin/cargo" ]; then
    cargo_bin="$HOME/.cargo/bin/cargo"
elif command -v brew >/dev/null 2>&1 && [ -x "$(brew --prefix rustup)/bin/cargo" ]; then
    cargo_bin="$(brew --prefix rustup)/bin/cargo"
else
    echo "Rust is required. Install Rustup and its stable toolchain first." >&2
    exit 1
fi

export PATH="$(dirname -- "$cargo_bin"):$PATH"

if [ "$#" -eq 0 ]; then
    set -- run --locked
fi
exec "$cargo_bin" "$@"
