# Test ports and reserved ports

Reserved deployment ports (**do not bind in tests/examples**): 9001, 8787,
8750-8769, 8250-8269, 17890, 1080, 8118.

Test block:
- wrouter API: 18787
- wrouter lanes: 28000-28099
- arouter gateway: 19001
- arouter admin/UI: 19002
- mock upstream: 19100
- WARP stand wrouter API: 18887
- WARP stand arouter gateway: 18901
- WARP stand UI API: 18902
- in-process tests: OS-assigned ephemeral loopback ports

All test/example listeners bind `127.0.0.1`. Each test process uses its own
data root under `.run/<name>/` or another scratch directory.

Production deployments should choose ports explicitly and keep the reserved
port block out of examples and test scripts.
