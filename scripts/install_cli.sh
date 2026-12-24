#!/usr/bin/env bash

set -e
set -x

cd ..
rm -rf soda_cli
mkdir soda_cli
cd soda_cli

uv venv .venv
# Dev builds live on the internal pypi-platform registry, which needs the read
# credentials in ~/.netrc (machine pypi-platform.dev.sodadata.io).
uv pip install --index-url https://pypi-platform.dev.sodadata.io/simple/ soda-core soda-postgres
