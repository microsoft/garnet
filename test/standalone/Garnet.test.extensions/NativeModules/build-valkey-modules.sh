#!/bin/bash
# Builds the Valkey modules that ValkeyModuleCompatibilityTests runs against Garnet, at the commits those tests
# were written against, and prints the environment variables that point the tests at them.
#
# usage: build-valkey-modules.sh <work-directory> [bloom] [json] [search]
#
# Requirements: git, a C/C++ toolchain, cmake and make; cargo for valkey-bloom. valkey-search builds its
# dependencies (gRPC and others) from source, which takes a while.
set -euo pipefail

BLOOM_COMMIT=4d34db27991f5b53b3e63b70a414001647040601
JSON_COMMIT=b0b6b63ececb8b8a32726241d0a563382838b435
SEARCH_COMMIT=c33d8c3edbca8a1594cd30871a07383ee0898476

work="${1:?usage: build-valkey-modules.sh <work-directory> [bloom] [json] [search]}"
shift
modules=("$@")
if [ ${#modules[@]} -eq 0 ]; then modules=(bloom json search); fi

here="$(cd "$(dirname "$0")" && pwd)"
header="$here/include/valkeymodule.h"
mkdir -p "$work"
work="$(cd "$work" && pwd)"

fetch() { # <name> <commit>
    local dir="$work/$1"
    if [ ! -d "$dir/.git" ]; then
        git clone "https://github.com/valkey-io/$1.git" "$dir"
    fi
    git -C "$dir" fetch --quiet origin "$2" || git -C "$dir" fetch --quiet origin
    git -C "$dir" checkout --quiet "$2"
}

for module in "${modules[@]}"; do
    case "$module" in
    bloom)
        fetch valkey-bloom "$BLOOM_COMMIT"
        # bindgen needs the compiler's own headers when clang's are not installed
        gcc_include="$(dirname "$(cc -print-file-name=include/stddef.h)")"
        (cd "$work/valkey-bloom" && BINDGEN_EXTRA_CLANG_ARGS="${BINDGEN_EXTRA_CLANG_ARGS:--I$gcc_include}" cargo build --release)
        echo "export GARNET_TEST_VALKEY_BLOOM=$work/valkey-bloom/target/release/libvalkey_bloom.so"
        ;;
    json)
        fetch valkey-json "$JSON_COMMIT"
        (cd "$work/valkey-json" && VALKEY_MODULE_H_PATH="$header" ./build.sh --release)
        echo "export GARNET_TEST_VALKEY_JSON=$work/valkey-json/build/src/libjson.so"
        ;;
    search)
        fetch valkey-search "$SEARCH_COMMIT"
        (cd "$work/valkey-search" && CMAKE_GENERATOR="${CMAKE_GENERATOR:-Unix Makefiles}" ./build.sh)
        echo "export GARNET_TEST_VALKEY_SEARCH=$work/valkey-search/.build-release/libsearch.so"
        ;;
    *)
        echo "unknown module '$module' (expected bloom, json or search)" >&2
        exit 1
        ;;
    esac
done
