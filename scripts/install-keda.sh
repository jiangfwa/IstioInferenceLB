#!/usr/bin/env bash
# Install KEDA 2.18.0 (operator + external-metrics apiserver) into this kind
# cluster, using mirrors that are reachable from here.
#
# Why not `kubectl apply -f https://.../keda-2.18.0.yaml` directly:
#   1. the upstream manifest points at ghcr.io, which Docker Desktop here cannot
#      pull from; the images have to come through ghcr.1ms.run and then be
#      `kind load`-ed (see scripts/kindload.sh);
#   2. the bundled admission webhooks need a third image (keda-admission-webhooks)
#      and a cert job; T14 only needs ScaledObjects, so we drop the
#      ValidatingWebhookConfiguration + its Deployment/Service. Without that
#      webhook, a bad ScaledObject is rejected by the CRD schema instead of at
#      admission time — good enough for a lab.
#
# usage: scripts/install-keda.sh            # install (idempotent)
#        scripts/install-keda.sh --dry-run  # only render the filtered manifest
set -euo pipefail

KEDA_VERSION="${KEDA_VERSION:-2.18.0}"
MIRROR_KEDA="ghcr.1ms.run/kedacore/keda:${KEDA_VERSION}"
MIRROR_APISERVER="ghcr.1ms.run/kedacore/keda-metrics-apiserver:${KEDA_VERSION}"
UPSTREAM="https://github.com/kedacore/keda/releases/download/v${KEDA_VERSION}/keda-${KEDA_VERSION}.yaml"
RAW="/tmp/keda-${KEDA_VERSION}-upstream.yaml"
FILTERED="/tmp/keda-${KEDA_VERSION}-kind.yaml"

log() { printf '\033[1;36m==>\033[0m %s\n' "$*"; }

log "downloading ${UPSTREAM}"
curl -fsSL -o "$RAW" "$UPSTREAM"

log "rewriting image refs -> ${MIRROR_KEDA%/*}, dropping admission webhooks"
python3 - "$RAW" "$FILTERED" "$MIRROR_KEDA" "$MIRROR_APISERVER" <<'PY'
import sys, yaml

src, dst, keda_img, apiserver_img = sys.argv[1:5]
DROP = {
    ("ValidatingWebhookConfiguration", "keda-admission"),
    ("Deployment", "keda-admission"),
    ("Service", "keda-admission-webhooks"),
}
IMAGES = {
    "ghcr.io/kedacore/keda:" : keda_img.rsplit(":", 1)[0] + ":",
    "ghcr.io/kedacore/keda-metrics-apiserver:" : apiserver_img.rsplit(":", 1)[0] + ":",
}

docs = []
for d in yaml.safe_load_all(open(src)):
    if not d:
        continue
    key = (d.get("kind"), (d.get("metadata") or {}).get("name"))
    if key in DROP:
        continue
    text = yaml.safe_dump(d, sort_keys=False)
    for old, new in IMAGES.items():
        text = text.replace(old, new)
    docs.append(text)

open(dst, "w").write("---\n" + "---\n".join(docs))
print("kept %d objects -> %s" % (len(docs), dst))
PY

if [[ "${1:-}" == "--dry-run" ]]; then
  log "dry-run: filtered manifest at $FILTERED"
  exit 0
fi

for img in "$MIRROR_KEDA" "$MIRROR_APISERVER"; do
  if ! docker image inspect "$img" >/dev/null 2>&1; then
    log "pulling $img"
    docker pull "$img"
  fi
  log "loading $img into kind nodes"
  scripts/kindload.sh "$img"
done

log "applying KEDA"
# --server-side: the scaledjobs CRD annotation blows past the 256KiB limit of
# client-side apply's last-applied-configuration.
kubectl apply --server-side --force-conflicts -f "$FILTERED"
kubectl -n keda rollout status deploy/keda-operator --timeout=180s
kubectl -n keda rollout status deploy/keda-metrics-apiserver --timeout=180s

log "waiting for v1beta1.external.metrics.k8s.io APIService"
kubectl wait --for=condition=Available apiservice/v1beta1.external.metrics.k8s.io --timeout=120s
log "KEDA ready."
