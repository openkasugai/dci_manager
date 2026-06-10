#!/bin/bash
set -e

if [ -z "$JWT_SECRET" ]; then
  echo "Error: JWT_SECRET environment variable is not set." >&2
  exit 1
fi

_base64 () { openssl base64 -e -A | tr '+/' '-_' | tr -d '='; }

header=$(echo -n '{"alg":"HS256","typ":"JWT"}' | _base64)

payload=$(echo -n "{\"role\":\"api_user\"}" | _base64)

signature=$(echo -n "$header.$payload" | openssl dgst -sha256 -hmac "$JWT_SECRET" -binary | _base64)

echo -n "$header.$payload.$signature"
