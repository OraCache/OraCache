#!/bin/sh
set -eu
case "${1:-}" in
  region-a) endpoint=api-gateway:28080 ;;
  region-b) endpoint=api-gateway-b:28080 ;;
  *) exit 2 ;;
esac
prefix="/grpcui/$1/"
set -- -plaintext -bind 0.0.0.0 -port 8080 -base-path "$prefix" -max-time 8 \
  -import-path /proto -proto gateway.proto -proto membership.proto \
  -method gateway.v1.CacheGateway.Get -method gateway.v1.CacheGateway.BatchGet \
  -method membership.v1.MembershipAdmin.GetMembership
case "${CONSOLE_WRITE:-false}" in
  true|True|TRUE|1|t|T)
    set -- "$@" -method gateway.v1.CacheGateway.Put -method gateway.v1.CacheGateway.Delete \
      -method gateway.v1.CacheGateway.BatchPut ;;
esac
exec /grpcui "$@" "$endpoint"
