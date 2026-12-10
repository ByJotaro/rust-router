# Parity probe

Run the same body against a reference endpoint and the Rust endpoint on test
ports, then compare the semantic fingerprint (status, SSE frames, finish
reasons, content length, tool-call count). Never point `--url` at live 9001.

```bash
python tests/parity/probe.py --url http://127.0.0.1:19100/v1/chat/completions \
  --body tests/parity/body-min.json --out /tmp/mock.json
python tests/parity/compare.py /tmp/go.json /tmp/rust.json
```
