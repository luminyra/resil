#!/bin/sh
# Run the NATS and Redis store suites against disposable servers, and the
# SQLCounterStore suite against SQLite and a disposable PostgreSQL server, in
# Docker.
set -eu
cd "$(dirname "$0")/.."
nats=
pg=
redis=
cleanup() {
    if [ -n "$nats" ]; then docker rm -fv "$nats" >/dev/null; fi
    if [ -n "$redis" ]; then docker rm -fv "$redis" >/dev/null; fi
    if [ -n "$pg" ]; then docker rm -fv "$pg" >/dev/null; fi
}
trap cleanup EXIT
nats=$(docker run -d --rm -p 127.0.0.1::4222 -p 127.0.0.1::8222 nats:2.12.15-alpine@sha256:b270f5e2428354c0335612694d7dd2fb588148e567a5757fdff325ef9c9332e6 -js -m 8222)
pg=$(docker run -d --rm -e POSTGRES_PASSWORD=test -e POSTGRES_DB=resil -p 127.0.0.1::5432 postgres:18.7@sha256:64c8b0d31e4ab6ea665e8426ea406a94bf52de3c05b3a4a8bf713704eefa9328)
host=$(docker port "$nats" 4222/tcp)
monitor=$(docker port "$nats" 8222/tcp)
export NATS_URL="nats://$host"
curl -fsS --retry 30 --retry-delay 1 --retry-connrefused "http://$monitor/healthz" >/dev/null
(cd nats && ${GO:-go} test -count=1 -race -tags=integration -run=TestIntegration ./...)

redis=$(docker run -d --rm -p 127.0.0.1::6379 redis:8.12.2-alpine@sha256:7c001f908c1ff6b7cb87fabf75dce17abea4de0f4a4a1e26d94a43a7c2a4ddb2)
export REDIS_URL="redis://$(docker port "$redis" 6379/tcp)"
attempts=90
until docker exec "$redis" redis-cli ping >/dev/null 2>&1; do
    attempts=$((attempts-1))
    if [ "$attempts" -eq 0 ]; then docker logs "$redis"; exit 1; fi
    sleep 1
done
(cd redis && ${GO:-go} test -count=1 -race -tags=integration -run=TestIntegration ./...)

pg_host=$(docker port "$pg" 5432/tcp)
attempts=90
until docker exec "$pg" pg_isready -h 127.0.0.1 -U postgres -d resil >/dev/null 2>&1; do
    attempts=$((attempts-1))
    if [ "$attempts" -eq 0 ]; then docker logs "$pg"; exit 1; fi
    sleep 1
done
export POSTGRES_DSN="postgres://postgres:test@$pg_host/resil?sslmode=disable"
# The module holds the drivers and replaces resil with this checkout, so it
# runs outside any go.work.
(cd internal/integration && GOWORK=off ${GO:-go} test -race -count=1 -v ./...)
