# Test ports and forbidden live ports

Forbidden (live): 9001, 8787, 8750-8769, 8250-8269, 17890, 1080, 8118.

Test:
- wrouter API: 18787
- wrouter lanes: 28000-28099
- arouter gateway: 19001
- arouter admin/UI: 19002
- mock upstream: 19100
- WARP stand wrouter API: 18887
- WARP stand arouter gateway: 18901
- WARP stand UI API: 18902
- ephemeral unit tests: 29000-29999

All listeners bind 127.0.0.1. Each test process uses `--data-root .run/<name>/`.
