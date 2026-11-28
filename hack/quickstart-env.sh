#!/bin/sh
set -eu

# Create local demo credentials once. Existing keys must survive restarts.
env_file="${1:-.env}"
umask 077
if [ -e "$env_file" ] || [ -L "$env_file" ]; then
  if [ ! -f "$env_file" ]; then
    echo "Credential path is not a regular file: $env_file" >&2
    exit 1
  fi
  echo "Keeping existing credentials: $env_file"
  exit 0
fi

temporary="$(mktemp "${env_file}.XXXXXX")"
trap 'rm -f "$temporary"' EXIT HUP INT TERM
token="$(openssl rand -hex 32)"
key="$(openssl rand -base64 32)"
printf 'ETL_API_TOKEN=%s\nETL_SPEC_ENCRYPTION_KEY=%s\n' "$token" "$key" > "$temporary"

# A hard link installs the complete file without replacing a concurrent
# creator's key. Temporary credentials are mode 0600 and always removed.
if ln "$temporary" "$env_file" 2>/dev/null; then
  echo "Created private credentials: $env_file"
elif [ -f "$env_file" ]; then
  echo "Keeping concurrently created credentials: $env_file"
else
  echo "Could not install credentials: $env_file" >&2
  exit 1
fi
echo "Enter ETL_API_TOKEN from this file in the Web UI; keep the key when reusing data."
