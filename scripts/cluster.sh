#!/usr/bin/env bash
# Creates or removes the lab: k3s (via k3d) with Flink, Kafka, and RustFS.
#
#   scripts/cluster.sh up      create everything and wait until it is ready
#   scripts/cluster.sh down    delete the cluster
#   scripts/cluster.sh status  show pods
#   scripts/cluster.sh start <component>
#                              start a component that only some levels need
#                              (they list it under `needs:` in level.yaml)
#   scripts/cluster.sh stop <component>
#                              stop its pods to free their memory; its data
#                              stays, and start brings it back
#   scripts/cluster.sh clean-images
#                              delete the images the lab built from this
#                              machine's Docker
#   scripts/cluster.sh app-image <jar> <name>
#                              build an application image with a job's jar in
#                              it and load it into the cluster (L12)
set -euo pipefail

CLUSTER=flink-quest
NS=flink
OPERATOR_VERSION=1.16.1
FLINK_IMAGE=flink:2.2.2-scala_2.12-java21
ROOT="$(cd "$(dirname "$0")/.." && pwd)"

# Lab-only keys of RustFS (k8s/rustfs.yaml).
S3_KEY=quest
S3_SECRET=questquest

k() { kubectl -n "$NS" "$@"; }

up() {
  if ! k3d cluster list "$CLUSTER" >/dev/null 2>&1; then
    # Host networking: NodePorts open directly on this machine's localhost,
    # and pods reach services that quest runs here. Linux only (Codespaces,
    # GitHub Actions).
    k3d cluster create "$CLUSTER" \
      --network host \
      --no-lb \
      --k3s-arg "--disable=traefik@server:0" \
      --k3s-arg "--disable=metrics-server@server:0" \
      --wait
  else
    # The cluster survives a stopped Codespace but its containers do not
    # restart on their own. Starting a running cluster is a no-op.
    k3d cluster start "$CLUSTER" --wait
  fi
  wait_for_api
  make_namespace

  kubectl_apply -f "$ROOT/k8s/rustfs.yaml" -f "$ROOT/k8s/kafka.yaml"
  echo "Waiting for storage and Kafka (the first start downloads images)..."
  k rollout status deployment/rustfs --timeout=300s
  wait_for_url http://localhost:30900/health
  make_bucket flink
  k rollout status statefulset/kafka --timeout=300s

  # Flink writes its recovery data to the bucket as soon as it starts.
  kubectl_apply -f "$ROOT/k8s/flink.yaml"
  k rollout status deployment/flink-jobmanager --timeout=600s
  k rollout status deployment/flink-taskmanager --timeout=600s
  wait_for_url http://localhost:30881/config
  echo "Flink is ready: http://localhost:30881"
  echo "Kafka is ready: localhost:30092 (for jobs: kafka:9092)"
}

# make_namespace creates the namespace. k3s can restart its API server once
# more right after it was ready, so one refused connection means nothing.
make_namespace() {
  local attempt
  for attempt in 1 2 3 4 5; do
    kubectl get namespace "$NS" >/dev/null 2>&1 && return 0
    kubectl create namespace "$NS" && return 0
    echo "creating the namespace failed (attempt $attempt); waiting for the API server" >&2
    sleep 3
    wait_for_api
  done
  return 1
}

# kubectl_apply applies manifests, retrying while the API server settles.
kubectl_apply() {
  local attempt
  for attempt in 1 2 3; do
    k apply "$@" >/dev/null && return 0
    echo "kubectl apply failed (attempt $attempt); waiting for the API server" >&2
    wait_for_api
    sleep 5
  done
  return 1
}

# wait_for_api waits up to 2 minutes for the API server and the node.
wait_for_api() {
  local deadline=$((SECONDS + 120))
  until kubectl get --raw=/readyz >/dev/null 2>&1; do
    if (( SECONDS > deadline )); then
      echo "The Kubernetes API server is not ready after 2 minutes. Try: make down && make up" >&2
      return 1
    fi
    sleep 2
  done
  # The node object appears a moment after the API server answers.
  until kubectl wait node --all --for=condition=Ready --timeout=60s >/dev/null 2>&1; do
    (( SECONDS < deadline )) || { echo "The Kubernetes node is not ready" >&2; return 1; }
    sleep 2
  done
}

# make_bucket creates a bucket in RustFS; 409 means it is already there.
make_bucket() {
  local code
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT \
    --aws-sigv4 "aws:amz:us-east-1:s3" --user "$S3_KEY:$S3_SECRET" "http://localhost:30900/$1")
  [[ "$code" == 200 || "$code" == 409 ]] || { echo "creating bucket $1: HTTP $code" >&2; return 1; }
}

start() {
  case "${1:-}" in
    operator) start_operator ;;
    lakehouse) start_lakehouse ;;
    adaptive) start_adaptive ;;
    *) echo "unknown component '${1:-}' (known: operator, lakehouse, adaptive)" >&2; return 2 ;;
  esac
}

# stop frees the memory of a component's pods. The adaptive scheduler has none
# of its own: `make down && make up` goes back to the default one.
stop() {
  case "${1:-}" in
    operator)
      # An application needs the operator to go away, so it goes first.
      if k get crd flinkdeployments.flink.apache.org >/dev/null 2>&1; then
        k delete flinkdeployment --all --timeout=120s
      fi
      k delete --ignore-not-found -f "$ROOT/k8s/app-rest.yaml"
      scale_down flink-kubernetes-operator ;;
    lakehouse) scale_down lakekeeper postgres ;;
    *) echo "unknown component '${1:-}' (known: operator, lakehouse)" >&2; return 2 ;;
  esac
}

scale_down() {
  local name
  for name in "$@"; do
    if k get deployment "$name" >/dev/null 2>&1; then
      k scale deployment "$name" --replicas=0
    else
      echo "$name is not installed"
    fi
  done
}

# start_operator installs the Flink Kubernetes Operator from the manifest
# rendered into k8s/operator.yaml (scripts/render-operator.sh), without its
# admission webhook: that one needs cert-manager, which the lab has no use for.
start_operator() {
  # The keys of the object storage, for the applications (L12's deployment.yaml).
  k create secret generic storage-keys --from-literal=access-key="$S3_KEY" --from-literal=secret-key="$S3_SECRET" \
    --dry-run=client -o yaml | kubectl_apply -f -
  if ! k get deployment flink-kubernetes-operator >/dev/null 2>&1; then
    # Server-side: the CRDs are too big for the annotation that client-side
    # apply keeps.
    kubectl apply --server-side --force-conflicts -f "$ROOT/k8s/operator.yaml" >/dev/null
    # kubectl wait fails on a CRD so new that it has no conditions yet.
    local deadline=$((SECONDS + 60))
    until k get flinkdeployments >/dev/null 2>&1; do
      (( SECONDS < deadline )) || { echo "Kubernetes does not know FlinkDeployment after a minute" >&2; return 1; }
      sleep 1
    done
  fi
  k scale deployment flink-kubernetes-operator --replicas=1 >/dev/null # after a stop
  k rollout status deployment/flink-kubernetes-operator --timeout=300s
  echo "The Flink Kubernetes Operator $OPERATOR_VERSION is ready (FlinkDeployment resources in namespace $NS)"
}

# start_lakehouse starts PostgreSQL and Lakekeeper, prepares the bucket and
# the warehouse "lake", and restarts Flink with CDC and Iceberg in its lib/.
start_lakehouse() {
  kubectl_apply -f "$ROOT/k8s/postgres.yaml"
  k rollout status deployment/postgres --timeout=300s
  make_bucket lake
  kubectl_apply -f "$ROOT/k8s/lakekeeper.yaml"
  k rollout status deployment/lakekeeper --timeout=300s
  wait_for_url http://localhost:30181/health
  local api=http://localhost:30181/management/v1 info
  info=$(curl -sSf "$api/info")
  if [[ "$info" != *'"bootstrapped":true'* ]]; then
    curl -sSf -X POST "$api/bootstrap" -H 'content-type: application/json' \
      -d '{"accept-terms-of-use": true}' >/dev/null
  fi
  # Lakekeeper hands this endpoint to every client with each table, so it
  # must work in pods and on this machine alike: the node's IP and RustFS's
  # NodePort. The IP can change when a Codespace restarts, so it is set again
  # on every start.
  local node_ip profile id
  node_ip=$(kubectl get node -o jsonpath='{.items[0].status.addresses[?(@.type=="InternalIP")].address}')
  profile='{
      "storage-profile": {"type": "s3", "bucket": "lake", "region": "us-east-1",
        "endpoint": "http://'"$node_ip"':30900", "path-style-access": true,
        "flavor": "s3-compat", "sts-enabled": false},
      "storage-credential": {"type": "s3", "credential-type": "access-key",
        "aws-access-key-id": "'"$S3_KEY"'", "aws-secret-access-key": "'"$S3_SECRET"'"}}'
  id=$(curl -sSf "$api/warehouse" | grep -o '"id":"[^"]*","warehouse-id":"[^"]*","name":"lake"' | cut -d'"' -f4 || true)
  if [[ -z "$id" ]]; then
    curl -sSf -X POST "$api/warehouse" -H 'content-type: application/json' \
      -d "{\"warehouse-name\": \"lake\", ${profile#\{}" >/dev/null
  else
    curl -sSf -X POST "$api/warehouse/$id/storage" -H 'content-type: application/json' -d "$profile" >/dev/null
  fi
  echo "Lakekeeper is ready: http://localhost:30181/catalog (warehouse lake)"

  local tag image
  tag=$(cat "$ROOT"/k8s/flink-lake/* | sha256sum | cut -c1-12)
  image="flink-quest/flink-lake:$tag"
  if [[ "$(k get deployment flink-jobmanager -o jsonpath='{.spec.template.spec.containers[0].image}')" != "$image" ]]; then
    if ! docker image inspect "$image" >/dev/null 2>&1; then
      echo "Building $image (the first build downloads about 700 MB)..."
      docker build -q -t "$image" "$ROOT/k8s/flink-lake" >/dev/null
    fi
    k3d image import "$image" -c "$CLUSTER" >/dev/null
    k set image deployment/flink-jobmanager "flink=$image" >/dev/null
    k set image deployment/flink-taskmanager "flink=$image" >/dev/null
  fi
  k rollout status deployment/flink-jobmanager --timeout=300s
  k rollout status deployment/flink-taskmanager --timeout=300s
  wait_for_url http://localhost:30881/config
  echo "Flink is ready with CDC and Iceberg"
}

# start_adaptive restarts the session cluster with the adaptive scheduler: a
# job then runs with the slots there are, and grows when more come. Its waits
# are shortened from minutes to seconds, so that a run shows them.
start_adaptive() {
  if ! k get configmap flink-config -o yaml | grep -q 'jobmanager.scheduler: adaptive'; then
    {
      k get configmap flink-config -o jsonpath='{.data.FLINK_PROPERTIES}'
      cat <<'OPTIONS'
jobmanager.scheduler: adaptive
jobmanager.adaptive-scheduler.submission.resource-stabilization-timeout: 3s
jobmanager.adaptive-scheduler.executing.cooldown-after-rescaling: 5s
jobmanager.adaptive-scheduler.executing.resource-stabilization-timeout: 5s
jobmanager.adaptive-scheduler.rescale-trigger.max-delay: 5s
OPTIONS
    } >/tmp/flink-properties
    k create configmap flink-config --from-file=FLINK_PROPERTIES=/tmp/flink-properties \
      --dry-run=client -o yaml | kubectl_apply -f -
    k rollout restart deployment/flink-jobmanager deployment/flink-taskmanager >/dev/null
  fi
  k rollout status deployment/flink-jobmanager --timeout=300s
  k rollout status deployment/flink-taskmanager --timeout=300s
  wait_for_url http://localhost:30881/config
  echo "Flink is ready with the adaptive scheduler (make down && make up goes back to the default one)"
}

# app_image builds the image of an application cluster: Flink with the job's
# jar in it. It runs in a subshell, whose trap also cleans up after a failure.
app_image() (
  jar="$1" name="$2"
  dir=$(mktemp -d)
  trap 'rm -rf "$dir"' EXIT
  cp "$jar" "$dir/job.jar"
  # The label makes each version its own image, as a real release would be.
  printf 'FROM %s\nCOPY job.jar /opt/flink/usrlib/job.jar\nLABEL release=%s\n' "$FLINK_IMAGE" "$name" >"$dir/Dockerfile"
  docker build -q -t "$name" "$dir" >/dev/null
  k3d image import "$name" -c "$CLUSTER" >/dev/null
)

# clean_images deletes what the lab built. `down` does not: the image of the
# lakehouse takes a download of about 700 MB to build again.
clean_images() {
  local images
  images=$(docker image ls --filter 'reference=flink-quest/*' --format '{{.Repository}}:{{.Tag}}')
  if [[ -z "$images" ]]; then echo "no images to delete"; return; fi
  xargs docker image rm <<<"$images"
}

# wait_for_url waits up to two minutes until url has answered three seconds
# in a row: a fresh pod can answer once and then settle for a moment.
wait_for_url() {
  local deadline=$((SECONDS + 120)) ok=0
  while (( ok < 3 )); do
    if curl -sSf -o /dev/null "$1" 2>/dev/null; then ok=$((ok + 1)); else ok=0; fi
    if (( SECONDS > deadline )); then
      echo "$1 does not answer steadily after two minutes. Try: make status" >&2
      return 1
    fi
    sleep 1
  done
}

case "${1:-}" in
  up) up ;;
  down)
    k3d cluster delete "$CLUSTER"
    echo "The images that the lab built are still in Docker; 'make clean-images' deletes them" ;;
  status) k get deployment,statefulset,pods -o wide ;;
  start) start "${2:-}" ;;
  stop) stop "${2:-}" ;;
  app-image) app_image "$2" "$3" ;;
  clean-images) clean_images ;;
  *) echo "usage: $0 up|down|status|start <component>|stop <component>|app-image <jar> <name>|clean-images" >&2; exit 2 ;;
esac
