#!/usr/bin/env sh
set -eu
SBT_VERSION=1.12.6
SBT_SHA256=e64a6c526a3bccc6b6785b13eed74585d38e6ceb19d5f058d4e6f1e64f18661a
ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
LAUNCHER_DIR="$ROOT/.tools"
if [ "${GITHUB_ACTIONS:-}" = true ]; then
  # setup-java's sbt cache includes the Coursier directory on Linux runners.
  LAUNCHER_DIR="${XDG_CACHE_HOME:-$HOME/.cache}/coursier/cascade-launchers"
fi
LAUNCHER="$LAUNCHER_DIR/sbt-launch-$SBT_VERSION.jar"
verify() {
  if command -v sha256sum >/dev/null; then
    digest=$(sha256sum < "$1")
  else
    digest=$(shasum -a 256 < "$1")
  fi
  [ "${digest%% *}" = "$SBT_SHA256" ] || { echo "Invalid sbt launcher checksum" >&2; exit 1; }
}
if [ ! -f "$LAUNCHER" ]; then
  mkdir -p "$LAUNCHER_DIR"
  tmp=$(mktemp "$LAUNCHER_DIR/launcher.XXXXXXXX")
  trap 'rm -f -- "$tmp"' EXIT
  artifact="org/scala-sbt/sbt-launch/$SBT_VERSION/sbt-launch-$SBT_VERSION.jar"
  for repo in https://repo.maven.apache.org/maven2 https://maven-central.storage-download.googleapis.com/maven2; do
    if curl --fail --location --silent --show-error --retry 2 --retry-max-time 30 \
        --connect-timeout 10 --max-time 60 --output "$tmp" "$repo/$artifact"; then
      verify "$tmp"
      mv "$tmp" "$LAUNCHER"
      break
    fi
  done
fi
verify "$LAUNCHER"
if [ "${1:-}" = --print-launcher ]; then
  printf '%s\n' "$LAUNCHER"
  exit 0
fi
exec java -Xms256m -Xmx2g -Dsbt.supershell=false -Dsbt.log.noformat=true -jar "$LAUNCHER" "$@"
