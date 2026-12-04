#!/bin/sh
# Entry point of docker/test/Dockerfile: initialise pgrx for the version
# asked for (once; the install is in a volume), then run its tests. Extra
# arguments go to `cargo pgrx test`, e.g. a test name filter.
set -eu
PG="${PG:-17}"
if ! ls "$HOME"/.pgrx/"$PG".*/pgrx-install/bin/pg_config >/dev/null 2>&1; then
  cargo pgrx init --pg"$PG" download
fi
# The volume keeps the install but not the config file pointing at it.
if ! grep -q "^pg$PG" "$HOME/.pgrx/config.toml" 2>/dev/null; then
  cargo pgrx init --pg"$PG" "$(ls -d "$HOME"/.pgrx/"$PG".*/pgrx-install/bin/pg_config | head -1)"
fi
exec cargo pgrx test pg"$PG" "$@"
