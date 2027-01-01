#!/bin/sh
# build.sh COMPILER RUNTIME OUTPUT: compile the programs in front, stage and ledger.
# COMPILER is a checkout of atto-source.cranelift with `orescranelift` built,
# RUNTIME one of atto-source.llvm. The programs are OUTPUT/NAME/native-cli.
set -eu
[ $# = 3 ] || { echo "usage: $0 COMPILER RUNTIME OUTPUT" >&2; exit 2; }
guests="$(cd "$(dirname "$0")" && pwd -P)"
for name in front stage ledger; do
  mkdir -p "$3/$name"
  "$1/target/debug/orescranelift" emit-hosted-nominal-object-v1 "$guests/$name/main.atto" > "$3/$name/main.o"
  bash "$2/scripts/build-native-source-cli.sh" "$3/$name/main.o" "$3/$name"
done
