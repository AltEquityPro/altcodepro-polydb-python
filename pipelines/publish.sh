#!/usr/bin/env bash
# Bump the version, test, build, publish to PyPI, then commit the version back to main.   publish.sh
#   needs PYPI_TOKEN and GITHUB_PAT in the environment; DRY_RUN=true stops after the build.
set -euo pipefail
cd "$(dirname "$0")/.."
work="$(mktemp -d)"; trap 'rm -rf "$work"' EXIT

version="$(python3 pipelines/next_version.py)"
echo "version to publish: $version"

python3 -m venv "$work/v"
"$work/v/bin/pip" install -q --upgrade pip build twine
"$work/v/bin/pip" install -q ".[all,test]"
pipelines/test.sh "$work/v"

"$work/v/bin/python" -m build --outdir "$work/dist" >/dev/null
"$work/v/bin/twine" check --strict "$work"/dist/*
# the built wheel installs on its own and reports the version being published
python3 -m venv "$work/clean"
"$work/clean/bin/pip" install -q "$work"/dist/*.whl
( cd "$work" && "$work/clean/bin/python" -c "import polydb,sys; sys.exit(0 if polydb.__version__ == '$version' else 'wheel reports ' + polydb.__version__)" )

if [[ "$(printf '%s' "${DRY_RUN:-false}" | tr '[:upper:]' '[:lower:]')" == true ]]; then
  echo "dry run: built $version, nothing published, nothing committed"; git checkout -q -- pyproject.toml src/polydb/__init__.py; exit 0
fi

TWINE_USERNAME=__token__ TWINE_PASSWORD="$PYPI_TOKEN" "$work/v/bin/twine" upload --non-interactive "$work"/dist/*

git add pyproject.toml src/polydb/__init__.py
if git diff --cached --quiet; then echo "published $version (the version was already committed)"; exit 0; fi
git -c user.name="AltCodePro pipeline" -c user.email="pipeline@users.noreply.github.com" commit -q -m "Release $version [skip ci]"
# the token stays in this process; it is never written to a git config file
auth="$(printf 'x-access-token:%s' "$GITHUB_PAT" | base64 | tr -d '\n')"
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=http.https://github.com/.extraheader GIT_CONFIG_VALUE_0="Authorization: Basic $auth"
for _ in 1 2 3; do
  if git push -q origin HEAD:main; then echo "published $version and committed it to main"; exit 0; fi
  git fetch -q origin main
  git -c user.name="AltCodePro pipeline" -c user.email="pipeline@users.noreply.github.com" rebase -q origin/main || break
done
echo "$version is on PyPI but the version commit could not be pushed; the next run picks the following number" >&2
exit 1
