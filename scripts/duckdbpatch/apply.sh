#!/bin/sh
# Rebuilds two objects of the prebuilt DuckDB 1.5.6 library with the patches in this folder.
#
# DuckDB keeps the footer details of every Parquet file it opens (parquet_metadata_cache).
#
# parquet-details-cache-size.patch: 1.5.6 limits that cache by an estimate that counts the column
#   chunks of one row group only. A file with 93 row groups and 256 columns counts 9 times less than
#   it holds, so the cache never reaches its limit and grows until the process is killed for memory.
#   DuckDB's main branch counts the real size.
# evict-details-before-spill.patch: when memory runs out, drop that cache before query data is written
#   to disk. In the upstream order a big query filled the temp folder and failed while the cache, now
#   counted right, still held gigabytes.
#
# Moving to another DuckDB version stops the build here: check whether it still needs them.
#
#   apply.sh <DuckDB source .tar.gz> <folder with libduckdb_static.a and libparquet_extension.a>
set -eu
SRC_TGZ=$1
LIB=$2
HERE=$(cd "$(dirname "$0")" && pwd)
{ grep -q "duckdb-go-bindings v0.10506.0" "$HERE/../../go.mod" && ! grep "duckdb-go-bindings/lib/linux-" "$HERE/../../go.mod" | grep -qv " v0.10506.0"; } || { echo "duckdbpatch is for DuckDB 1.5.6 only: check whether the new version still needs it" >&2; exit 1; }
W=$(mktemp -d)
trap 'rm -rf "$W"' EXIT
tar xzf "$SRC_TGZ" -C "$W" --strip-components 1

# git apply: the Go image has no patch(1). It skips files silently inside another repository, so check.
for p in "$HERE"/*.patch; do
  (cd "$W" && GIT_CEILING_DIRECTORIES=$(dirname "$W") git apply "$p")
done
for f in extension/parquet/parquet_file_metadata_cache.cpp src/storage/buffer/buffer_pool.cpp; do
  grep -q "Arc fix" "$W/$f" || { echo "$f was not patched" >&2; exit 1; }
done

INC="-I$W/src/include -I$W/extension/parquet/include"
for d in parquet thrift fsst miniz re2 utf8proc/include zstd/include snappy lz4 brotli/include mbedtls/include fmt/include concurrentqueue fast_float yyjson/include hyperloglog skiplist fastpforlib tdigest pcg jaro_winkler vergesort httplib pdqsort ska_sort; do
  INC="$INC -I$W/third_party/$d"
done

# replace <archive> <object> <source>: compile the source and swap that one object.
replace() {
  ar t "$LIB/$1" | grep -qx "$2" || { echo "$2 is not in $1" >&2; exit 1; }
  # shellcheck disable=SC2086
  g++ -std=c++17 -O3 -DNDEBUG -DDUCKDB_STATIC_BUILD -fPIC $INC -c "$3" -o "$W/$2"
  mkdir -p "$W/before" && (cd "$W/before" && ar x "$LIB/$1" "$2")
  for o in "$W/before/$2" "$W/$2"; do nm "$o" | awk '$(NF-1) == "T" {print $NF}' | sort -u > "$o.symbols"; done
  { [ -s "$W/before/$2.symbols" ] && cmp -s "$W/before/$2.symbols" "$W/$2.symbols"; } || { echo "$2: the rebuilt object does not export the same functions" >&2; exit 1; }
  chmod u+w "$LIB" "$LIB/$1"
  (cd "$W" && ar r "$LIB/$1" "$2")
  [ "$(ar p "$LIB/$1" "$2" | sha256sum)" = "$(sha256sum < "$W/$2")" ] || { echo "$2 was not replaced in $1" >&2; exit 1; }
  echo "patched $1: $2"
}

replace libparquet_extension.a parquet_file_metadata_cache.cpp.o "$W/extension/parquet/parquet_file_metadata_cache.cpp"

# DuckDB builds this folder as one source file, in the order of its CMakeLists.txt.
B=$W/src/storage/buffer
sed -n 's/^ *\([a-z_]*\.cpp\).*/#include "\1"/p' "$B/CMakeLists.txt" > "$B/ub_duckdb_storage_buffer.cpp"
replace libduckdb_static.a ub_duckdb_storage_buffer.cpp.o "$B/ub_duckdb_storage_buffer.cpp"
