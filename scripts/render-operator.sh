#!/usr/bin/env bash
# Renders the Flink Kubernetes Operator's Helm chart into k8s/operator.yaml,
# so that learners need no Helm. For maintainers, when the version changes.
# Needs docker.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
VERSION=$(sed -n 's/^OPERATOR_VERSION=//p' "$ROOT/scripts/cluster.sh")
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
curl -sSfL -o "$work/chart.tgz" \
  "https://archive.apache.org/dist/flink/flink-kubernetes-operator-$VERSION/flink-kubernetes-operator-$VERSION-helm.tgz"
{
  echo "# Rendered by scripts/render-operator.sh from the Helm chart of the Flink"
  echo "# Kubernetes Operator $VERSION. Do not edit."
  docker run --rm -v "$work:/w" alpine/helm:3.19.0 template flink-kubernetes-operator /w/chart.tgz \
    --namespace flink --include-crds \
    --set webhook.create=false \
    --set 'watchNamespaces={flink}' \
    --set jobServiceAccount.create=false \
    --set rbac.jobRole.create=false \
    --set rbac.jobRoleBinding.create=false \
    --set operatorPod.resources.requests.memory=384Mi \
    --set operatorPod.resources.limits.memory=768Mi |
    # The operator looks at its deployments every minute, and at one that is
    # starting every ten seconds. A lab has only one, and somebody waiting.
    sed -E -e 's/# (kubernetes.operator.reconcile.interval:) 60 s/\1 15 s/' \
      -e 's/# (kubernetes.operator.observer.progress-check.interval:) 10 s/\1 5 s/' \
      -e 's/# (kubernetes.operator.observer.rest-ready.delay:) 10 s/\1 5 s/'
} >"$ROOT/k8s/operator.yaml"
echo "wrote k8s/operator.yaml ($(grep -c '^kind:' "$ROOT/k8s/operator.yaml") resources)"
