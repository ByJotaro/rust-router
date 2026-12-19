// Shaped opencode gate probe through a local HTTP proxy (route64 front).
// Usage: bun route64_probe.mjs <proxy_url> [ua]
const proxy = process.argv[2] || 'http://127.0.0.1:12854';
const uaArg = process.argv[3];
const fs = require('fs');
const path = require('path');
const bodyPath = path.join(__dirname, 'route64_probe_body.json');
const body = fs.readFileSync(bodyPath);
const now = Date.now();
// Valid descending-timestamp session prefix: ((0x1B000000000 - ms) << 12) | 0xFFE
const sid = 'ses_' + ((((BigInt(0x1b000000000) - BigInt(now)) << 12n) | 0xFFEn)
  .toString(16).padStart(12, '0')) + 'abcdefghijklmn';
const uas = [
  'opencode/1.19.7 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4',
  'opencode/2.5.1/cli',
];
const list = uaArg ? [uaArg] : uas;
let last = { status: 0, error: 'no attempt' };
for (const ua of list) {
  const t0 = Date.now();
  try {
    const r = await fetch('https://opencode.ai/inference/v1/chat/completions', {
      method: 'POST',
      proxy,
      headers: {
        Authorization: 'Bearer public',
        'Content-Type': 'application/json',
        'User-Agent': ua,
        'x-opencode-client': 'cli',
        'x-opencode-project': 'global',
        'x-opencode-session': sid,
        'x-opencode-session-id': sid,
        'x-opencode-request': 'msg_w' + now,
      },
      body,
      ssl: { rejectUnauthorized: false },
    });
    const txt = await r.text();
    last = { status: r.status, retryAfter: r.headers.get('retry-after'), ms: Date.now() - t0, ua, head: txt.slice(0, 120) };
    if (r.status === 200) break;
  } catch (e) {
    last = { status: 0, error: String(e), ms: Date.now() - t0, ua };
  }
}
console.log(JSON.stringify(last));
