#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
compose() {
  docker compose -f compose.yaml --profile verification "$@"
}
case "${1:-verify}" in
  verify)
    : "${COMPOSE_PROJECT_NAME:?set a new lowercase project name for this disposable run}"
    export TRAIL_TEST_CONTROLS=true
    compose config --quiet
    docker build --target check --build-arg "GO_IMAGE=${TRAIL_GO_IMAGE:-golang:1.24.2-bookworm}" --build-arg "GOPROXY=${TRAIL_GOPROXY:-https://proxy.golang.org,direct}" .
    compose build api legacy modern
    compose up -d --wait --wait-timeout 100 postgres rabbit api sim-alpha sim-beta
    compose run --rm --no-deps witness /verify/public.py seed
    compose exec -T rabbit rabbitmqctl -q list_queues name messages_ready consumers
    compose up -d --wait --wait-timeout 90 legacy modern
    legacy_image="$(docker inspect --format '{{.Image}}' "$(compose ps -q legacy)")"
    modern_image="$(docker inspect --format '{{.Image}}' "$(compose ps -q modern)")"
    test -n "$legacy_image"
    test -n "$modern_image"
    test "$legacy_image" != "$modern_image"
    printf 'Executor image identities\nlegacy %s\nmodern %s\n' "$legacy_image" "$modern_image"
    compose up -d issuer-a issuer-b
    compose run --rm --no-deps witness /verify/public.py cut
    compose stop sim-alpha
    compose run --rm --no-deps witness /verify/public.py outage
    compose run --rm --no-deps --user '0:0' sim-alpha journal -root /journals -device slow-a -require-clean
    compose start sim-alpha
    compose run --rm --no-deps witness /verify/public.py check
    compose stop issuer-a issuer-b
    compose exec -T rabbit rabbitmqctl -q list_queues name messages_ready consumers
    compose exec -T postgres psql -v ON_ERROR_STOP=1 -U trailhandoff -d trailhandoff -c "SELECT device_id,state,count(*) FROM commands GROUP BY device_id,state ORDER BY device_id,state"
    compose ps -a
    ;;
  status) compose ps -a ;;
  logs) compose logs --no-color api sim-alpha sim-beta legacy modern issuer-a issuer-b ;;
  handoff)
    # Runs the dispatch-group handover witness against a stack left up by
    # `verify`, then restarts the coordinator to prove the boundary survives
    # a coordination-service restart.
    : "${COMPOSE_PROJECT_NAME:?set the same project name used for the verify run}"
    export TRAIL_TEST_CONTROLS=true
    compose run --rm --no-deps witness /verify/handoff.py handoff
    compose restart api
    compose run --rm --no-deps witness /verify/handoff.py restart
    ;;
  down) compose down --volumes --remove-orphans ;;
  *) printf '%s\n' 'usage: sh verify/topology.sh [verify|status|logs|handoff|down]' >&2; exit 2 ;;
esac
