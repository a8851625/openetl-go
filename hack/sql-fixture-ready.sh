#!/usr/bin/env bash
# Source from a fixture owner. Query stdout must be exactly the expected row;
# exec success, socket availability and cached health alone are insufficient.
wait_sql_fixture() {
  local backend="$1" work="$2" attempts="$3" interval="$4"
  shift 4
  local attempt code=0 output=""
  for ((attempt=0; attempt<attempts; attempt++)); do
    if "$@" >"$work/probe.stdout" 2>"$work/probe.stderr"; then
      code=0
    else
      code=$?
    fi
    output="$(cat "$work/probe.stdout")"
    if [ "$code" = 0 ] && [ "$output" = 1 ]; then return 0; fi
    if ((attempt+1<attempts)); then sleep "$interval"; fi
  done
  echo "$backend did not become ready; last SQL probe exit $code" >&2
  echo "stdout: $output" >&2
  cat "$work/probe.stderr" >&2
  return 1
}
