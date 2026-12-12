#!/usr/bin/env sh
# Contract-map audit. See docs/PORTING-RULES.ru.md.
set -eu
exec cargo run -q -p port-audit
