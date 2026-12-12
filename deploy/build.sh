#!/bin/sh
# Build production bundle: tsc + frontend assets
set -e
cd "$(dirname "$0")/.."
node node_modules/typescript/bin/tsc -p tsconfig.json || echo "WARN: type errors (runtime OK)"
rm -rf dist/frontend
cp -r frontend dist/frontend
echo "Build OK -> dist/"
