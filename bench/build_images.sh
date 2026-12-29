#!/usr/bin/env bash
# Builds the test images for amd64 and pushes them to Docker Hub: busybox with a random file,
# so the size does not shrink after compression. Log in first: sudo podman login docker.io
#   REGISTRY=<login>/edge-task ./bench/build_images.sh
set -euo pipefail

: "${REGISTRY:?Set REGISTRY, e.g. REGISTRY=login/edge-task}"
read -r -a BUILDER <<< "${BUILDER:-sudo podman}"
DIR="$(mktemp -d -p "${HOME}")"
trap 'rm -rf "${DIR}"' EXIT

for entry in light:0 size-50:50 size-100:103 size-250:260 size-500:523 fn-a:103 fn-b:103 fn-c:103 fn-d:103; do
  tag="${entry%:*}"
  image="docker.io/${REGISTRY}:${tag}"
  echo "==> ${image}"
  head -c "${entry#*:}MB" /dev/urandom > "${DIR}/data"
  printf 'FROM docker.io/library/busybox:1.37\nCOPY data /data\n' > "${DIR}/Dockerfile"
  "${BUILDER[@]}" build --platform linux/amd64 -t "${image}" "${DIR}"
  "${BUILDER[@]}" push "${image}"
done
echo "==> Images pushed to docker.io/${REGISTRY}"
