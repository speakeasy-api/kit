#!/bin/sh
# Prints one fresh GitHub OIDC token for the audience in $1.
set -eu
: "${ACTIONS_ID_TOKEN_REQUEST_URL:?}" "${ACTIONS_ID_TOKEN_REQUEST_TOKEN:?}"
response=$(mktemp)
trap 'rm -f "$response"' EXIT
bearer=$ACTIONS_ID_TOKEN_REQUEST_TOKEN
unset ACTIONS_ID_TOKEN_REQUEST_TOKEN
printf 'Authorization: bearer %s\n' "$bearer" | \
  curl -fsS --get --connect-timeout 3 --max-time 4 --retry 1 --retry-connrefused \
    --header @- --data-urlencode "audience=$1" -o "$response" "$ACTIONS_ID_TOKEN_REQUEST_URL"
jq -er .value "$response"
