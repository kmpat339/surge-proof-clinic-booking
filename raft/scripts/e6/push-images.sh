#!/usr/bin/env bash
# Build the raft-node, booking-api and loadgen images for the stack's CPU
# architecture and push them to the stack's ECR repositories.
# Run from anywhere after `terraform apply`; needs docker buildx and the AWS CLI.
#
#   raft/scripts/e6/push-images.sh            # arm64 (Graviton), tag latest
#   ARCH=amd64 TAG=v2 raft/scripts/e6/push-images.sh
set -euo pipefail
ROOT=$(cd "$(dirname "$0")/../../.." && pwd)
TF="$ROOT/raft/deploy/terraform"
ARCH=${ARCH:-arm64}
TAG=${TAG:-latest}
REGION=${AWS_REGION:-$(terraform -chdir="$TF" output -raw -no-color region 2>/dev/null || echo us-east-1)}

ecr() { terraform -chdir="$TF" output -json ecr | python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }
RAFT=$(ecr raft-node)
API=$(ecr booking-api)
LG=$(ecr loadgen)
REGISTRY=${RAFT%%/*}

aws ecr get-login-password --region "$REGION" | docker login --username AWS --password-stdin "$REGISTRY"
build() { # dockerfile image
  docker buildx build --platform "linux/$ARCH" -f "$ROOT/$1" -t "$2:$TAG" --push "$ROOT"
}
build raft/deploy/docker/Dockerfile.raftnode "$RAFT"
build raft/deploy/docker/Dockerfile.loadgen "$LG"
# The team's booking image; its Dockerfile pins GOARCH=amd64, so for arm64
# nodes build it with the arch overridden.
if [ "$ARCH" = amd64 ]; then
  build Dockerfile "$API"
else
  sed 's/GOARCH=amd64/GOARCH=arm64/' "$ROOT/Dockerfile" > "$ROOT/.Dockerfile.$ARCH"
  trap 'rm -f "$ROOT/.Dockerfile.$ARCH"' EXIT
  build ".Dockerfile.$ARCH" "$API"
fi
echo "pushed $RAFT:$TAG $API:$TAG $LG:$TAG ($ARCH)"
echo "instances pull at boot; if they are already up, run: raft/scripts/e6/ablate.sh --reset  (restarts the nodes on the new image)"
