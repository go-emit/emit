#!/usr/bin/env bash
# prepare-release.sh <version>
#
# Run this ONCE before tagging a release.
# It removes the local `replace` directive from otel/go.mod and pins it to
# the published core version, then re-tidies.
#
# Usage:
#   ./scripts/prepare-release.sh v1.0.0
set -euo pipefail

VERSION="${1:?usage: $0 <version>  e.g. v1.0.0}"

cd "$(git rev-parse --show-toplevel)"

echo "==> Pinning otel/go.mod to github.com/go-emit/emit ${VERSION}"

# Remove the replace directive and update the require line.
go -C otel get "github.com/go-emit/emit@${VERSION}"

# Remove any remaining replace directives for the core module.
sed -i.bak '/replace github\.com\/go-emit\/emit =>/d' otel/go.mod
rm -f otel/go.mod.bak

go -C otel mod tidy

echo "==> otel/go.mod updated. Diff:"
git diff otel/go.mod

echo ""
echo "Review the diff, then commit and tag:"
echo "  git add otel/go.mod otel/go.sum"
echo "  git commit -m 'chore: pin otel to ${VERSION}'"
echo "  git tag ${VERSION}"
echo "  git tag otel/${VERSION}"
echo "  git push origin main ${VERSION} otel/${VERSION}"
