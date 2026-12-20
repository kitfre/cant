#!/bin/sh
# Opt-in, offline: sh scripts/test-sdk-types.sh /path/to/cant
# Target local mypy 1.18.2; never execute the consumer.
set -eu
[ "$#" -eq 1 ] || { echo "usage: sh $0 /path/to/cant" >&2; exit 2; }
MYPY=${MYPY:-$(command -v mypy || true)}
: "${MYPY:?set MYPY to the absolute path of a local mypy}"
for tool in "$@" "$MYPY"; do
    case $tool in
        /*) [ -f "$tool" ] && [ -x "$tool" ] && continue ;;
    esac
    echo "expected an absolute executable path: $tool" >&2
    exit 2
done

stage=$(mktemp -d "${TMPDIR:-/tmp}/cant-sdk.XXXXXXXX")
trap 'rm -rf "$stage"' EXIT
trap 'exit 1' HUP INT TERM
cp "$(dirname "$0")/cant_consumer.py" "$stage/"

isolated() {
    env -i HOME="$PWD" TMPDIR="$PWD" PATH=/usr/bin:/bin "$@"
}

stubs() {
    isolated "$1" sdk stubs > "$2"
    if [ ! -s "$2" ]; then
        echo "empty SDK export: $2" >&2
        exit 1
    fi
}

(
    CDPATH= cd "$stage"
    stubs "$1" cant.pyi
    isolated "$MYPY" --config-file= --strict --python-version 3.11 \
        --no-incremental --no-site-packages --show-error-codes \
        --warn-unused-ignores --enable-error-code ignore-without-code \
        cant.pyi cant_consumer.py
)
