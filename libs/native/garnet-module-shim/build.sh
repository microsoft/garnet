#!/bin/sh
# Builds libgarnet_module_shim.so (Linux). Usage: build.sh <output-directory>
set -e
here="$(cd "$(dirname "$0")" && pwd)"
out="${1:-$here}"
if ! command -v "${CC:-cc}" >/dev/null 2>&1; then
    echo "garnet-module-shim: no C compiler found (set CC); native module support will be unavailable in this build"
    exit 0
fi
mkdir -p "$out"
${CC:-cc} -std=gnu11 -O2 -fPIC -fvisibility=hidden -Wall -Wextra -Wno-unused-parameter -Wno-cast-function-type \
    -shared -o "$out/libgarnet_module_shim.so" "$here/garnet_module_shim.c"
