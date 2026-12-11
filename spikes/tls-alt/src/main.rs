// Standalone ClientHello-shaping spike for the ai-router opencode CLI hello.
//
// Build (ring):   cargo build --release
// Build (aws-lc): cargo build --release --no-default-features --features aws-lc-rs
//
// Run:
//   hello-dump --out <prefix> [--raw-mlkem] [--diff <oracle.hex>]
//
// --raw-mlkem  : advertise 4588 but send a 1216-byte placeholder share (ring has
//                no MLKEM). Without it the plan asks the provider for a real
//                X25519MLKEM768 share (aws-lc-rs).
// --diff       : compare the captured record with the Go/uTLS oracle hex dump.

use std::fmt::Write as _;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::time::{Duration, SystemTime, UNIX_EPOCH};


use rustls::client::{
    CapturesClientHello, ClientHelloAdvertisedCipherSuites, ClientHelloAdvertisedSupportedGroups,
    ClientHelloAlpnProtocols, ClientHelloContext, ClientHelloCustomizer, ClientHelloExactExtension,
    ClientHelloExactExtensions, ClientHelloExtensionOrder, ClientHelloKeySharePlan,
    ClientHelloPlan, ClientHelloRawKeyShare, ClientHelloRawKeyShares,
    ClientHelloSupportedVersions,
};
use rustls::{CipherSuite, NamedGroup, ProtocolVersion};

const HOST: &str = "opencode.ai";

// ---------------------------------------------------------------------------
// Spec, transcribed from D:/src/ai-router/internal/route/transport_cli.go
// cliHelloSpec() (captured 2026-10-22 by MITM).
// ---------------------------------------------------------------------------

const CIPHERS: [u16; 17] = [
    4865, 4866, 4867, 49195, 49199, 49196, 49200, 52393, 52392, 49161, 49171, 49162, 49172, 156,
    157, 47, 53,
];

const GROUPS: [u16; 4] = [4588, 29, 23, 24]; // X25519MLKEM768, X25519, P-256, P-384

const SIGALGS: [u16; 11] = [
    0x0403, 0x0804, 0x0401, 0x0503, 0x0805, 0x0501, 0x0806, 0x0601, 0x0807, 0x0603, 0x0201,
];

// Extension order as emitted by uTLS for this preset.
const EXT_ORDER: [u16; 13] = [0, 23, 65281, 10, 11, 35, 16, 5, 13, 18, 51, 45, 43];

fn ciphers() -> Vec<CipherSuite> {
    CIPHERS.iter().map(|v| CipherSuite::from(*v)).collect()
}

fn groups() -> Vec<NamedGroup> {
    GROUPS.iter().map(|v| NamedGroup::from(*v)).collect()
}

fn sni_payload() -> Vec<u8> {
    let host = HOST.as_bytes();
    let mut v = Vec::with_capacity(5 + host.len());
    v.extend_from_slice(&((host.len() + 3) as u16).to_be_bytes()); // server_name_list
    v.push(0); // host_name
    v.extend_from_slice(&(host.len() as u16).to_be_bytes());
    v.extend_from_slice(host);
    v
}

fn alpn_payload() -> Vec<u8> {
    let proto = b"http/1.1";
    let mut v = Vec::with_capacity(3 + proto.len());
    v.extend_from_slice(&((proto.len() + 1) as u16).to_be_bytes());
    v.push(proto.len() as u8);
    v.extend_from_slice(proto);
    v
}

fn groups_payload() -> Vec<u8> {
    let mut v = Vec::with_capacity(2 + GROUPS.len() * 2);
    v.extend_from_slice(&((GROUPS.len() * 2) as u16).to_be_bytes());
    for g in GROUPS {
        v.extend_from_slice(&g.to_be_bytes());
    }
    v
}

fn sigalgs_payload() -> Vec<u8> {
    let mut v = Vec::with_capacity(2 + SIGALGS.len() * 2);
    v.extend_from_slice(&((SIGALGS.len() * 2) as u16).to_be_bytes());
    for s in SIGALGS {
        v.extend_from_slice(&s.to_be_bytes());
    }
    v
}

fn versions_payload() -> Vec<u8> {
    // TLS 1.3, TLS 1.2
    vec![4, 0x03, 0x04, 0x03, 0x03]
}

fn exact(t: u16, body: &[u8]) -> ClientHelloExactExtension {
    ClientHelloExactExtension::new(t, body.to_vec()).expect("exact extension")
}

// ---------------------------------------------------------------------------

#[derive(Debug, Default)]
struct HelloCapture(Mutex<Option<Vec<u8>>>);

impl CapturesClientHello for HelloCapture {
    fn capture_client_hello(&self, bytes: &[u8]) -> Result<(), rustls::Error> {
        *self.0.lock().unwrap() = Some(bytes.to_vec());
        Ok(())
    }
}

#[derive(Debug)]
struct PlanCustomizer {
    raw_mlkem: bool,
    capture: Arc<HelloCapture>,
}

impl ClientHelloCustomizer for PlanCustomizer {
    fn build_client_hello_plan(
        &self,
        _ctx: ClientHelloContext<'_>,
    ) -> Result<Option<ClientHelloPlan>, rustls::Error> {
        let order = ClientHelloExtensionOrder::try_from(EXT_ORDER.to_vec())?;
        let advertised_ciphers =
            ClientHelloAdvertisedCipherSuites::try_from(ciphers())?;
        let advertised_groups =
            ClientHelloAdvertisedSupportedGroups::try_from(groups())?;
        let versions = ClientHelloSupportedVersions::try_from(vec![
            ProtocolVersion::TLSv1_3,
            ProtocolVersion::TLSv1_2,
        ])?;
        let alpn = ClientHelloAlpnProtocols::try_from(vec![b"http/1.1".to_vec()])?;

        let mut keyshare_groups = vec![NamedGroup::X25519MLKEM768, NamedGroup::X25519];
        let mut raw_shares: Option<ClientHelloRawKeyShares> = None;
        if self.raw_mlkem {
            // ring cannot generate an MLKEM share; keep the wire shape (group,
            // order, 1216-byte payload) for the structural diff only.
            keyshare_groups = vec![NamedGroup::X25519];
            raw_shares = Some(ClientHelloRawKeyShares::try_from(vec![
                ClientHelloRawKeyShare::new_at(0, NamedGroup::X25519MLKEM768, vec![0u8; 1216])?,
            ])?);
        }
        let key_share = ClientHelloKeySharePlan::try_from(keyshare_groups)?;

        let exact_exts = ClientHelloExactExtensions::try_from(vec![
            exact(0, &sni_payload()),
            exact(23, &[]),                     // extended_master_secret
            exact(65281, &[0]),                 // renegotiation_info (empty)
            exact(11, &[1, 0]),                 // ec_point_formats: uncompressed
            exact(35, &[]),                     // session_ticket (request)
            exact(16, &alpn_payload()),         // ALPN
            exact(5, &[1, 0, 0, 0, 0]),         // status_request (OCSP, empty)
            exact(13, &sigalgs_payload()),      // signature_algorithms
            exact(18, &[]),                     // SCT
            exact(45, &[1, 1]),                 // psk_key_exchange_modes: psk_dhe_ke
            exact(43, &versions_payload()),     // supported_versions
        ])?;

        let mut plan = ClientHelloPlan::new()
            .with_extension_order(order)
            .with_advertised_cipher_suites(advertised_ciphers)
            .with_advertised_supported_groups(advertised_groups)
            .with_supported_versions(versions)
            .with_alpn_protocols(alpn)
            .with_key_share_plan(key_share)
            .with_exact_extensions(exact_exts)
            .with_capture(self.capture.clone());
        if let Some(raw) = raw_shares {
            plan = plan.with_raw_key_shares(raw);
        }
        Ok(Some(plan))
    }
}

// ---------------------------------------------------------------------------
// ClientHello parser (record + handshake, extension bodies).
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
struct Ext {
    typ: u16,
    body: Vec<u8>,
}

#[derive(Clone, Debug)]
struct Hello {
    record_type: u8,
    record_version: u16,
    record_len: usize,
    handshake_type: u8,
    handshake_len: usize,
    legacy_version: u16,
    random: [u8; 32],
    session_id: Vec<u8>,
    ciphers: Vec<u16>,
    comps: Vec<u8>,
    exts: Vec<Ext>,
}

fn u16_at(b: &[u8], at: usize) -> Result<u16, String> {
    b.get(at..at + 2)
        .map(|s| u16::from_be_bytes([s[0], s[1]]))
        .ok_or_else(|| format!("short at {at}"))
}

fn u24_at(b: &[u8], at: usize) -> Result<usize, String> {
    b.get(at..at + 3)
        .map(|s| ((s[0] as usize) << 16) | ((s[1] as usize) << 8) | s[2] as usize)
        .ok_or_else(|| format!("short at {at}"))
}

fn parse_hello(rec: &[u8]) -> Result<Hello, String> {
    if rec.len() < 5 {
        return Err("record shorter than 5".into());
    }
    let record_type = rec[0];
    let record_version = u16_at(rec, 1)?;
    let record_len = u16_at(rec, 3)? as usize;
    let hs = &rec[5..];
    if hs.len() < 4 {
        return Err("handshake shorter than 4".into());
    }
    let handshake_type = hs[0];
    let handshake_len = u24_at(hs, 1)?;
    let p = &hs[4..];
    let legacy_version = u16_at(p, 0)?;
    let mut random = [0u8; 32];
    random.copy_from_slice(p.get(2..34).ok_or("short random")?);
    let mut at = 34;
    let sid_len = *p.get(at).ok_or("short sid len")? as usize;
    at += 1;
    let session_id = p.get(at..at + sid_len).ok_or("short sid")?.to_vec();
    at += sid_len;
    let cs_len = u16_at(p, at)? as usize;
    at += 2;
    let cs_raw = p.get(at..at + cs_len).ok_or("short ciphers")?;
    let ciphers = cs_raw
        .chunks_exact(2)
        .map(|c| u16::from_be_bytes([c[0], c[1]]))
        .collect();
    at += cs_len;
    let comp_len = *p.get(at).ok_or("short comp len")? as usize;
    at += 1;
    let comps = p.get(at..at + comp_len).ok_or("short comps")?.to_vec();
    at += comp_len;
    let exts_len = u16_at(p, at)? as usize;
    at += 2;
    let ext_raw = p.get(at..at + exts_len).ok_or("short ext block")?;
    let mut exts = Vec::new();
    let mut e = 0usize;
    while e < ext_raw.len() {
        let typ = u16_at(ext_raw, e)?;
        let len = u16_at(ext_raw, e + 2)? as usize;
        let body = ext_raw
            .get(e + 4..e + 4 + len)
            .ok_or("short ext body")?
            .to_vec();
        exts.push(Ext { typ, body });
        e += 4 + len;
    }
    Ok(Hello {
        record_type,
        record_version,
        record_len,
        handshake_type,
        handshake_len,
        legacy_version,
        random,
        session_id,
        ciphers,
        comps,
        exts,
    })
}

fn is_grease(v: u16) -> bool {
    (v & 0x0f0f) == 0x0a0a && (v >> 8) as u8 == v as u8
}

fn hex(b: &[u8]) -> String {
    let mut s = String::with_capacity(b.len() * 2);
    for x in b {
        let _ = write!(s, "{x:02x}");
    }
    s
}

fn csv_u16(v: &[u16]) -> String {
    v.iter()
        .map(|x| x.to_string())
        .collect::<Vec<_>>()
        .join(",")
}

fn parse_alpn(body: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    if body.len() < 2 {
        return out;
    }
    let list_len = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut at = 2;
    let end = (2 + list_len).min(body.len());
    while at < end {
        let n = body[at] as usize;
        at += 1;
        if at + n > body.len() {
            break;
        }
        out.push(String::from_utf8_lossy(&body[at..at + n]).into_owned());
        at += n;
    }
    out
}

fn parse_groups(body: &[u8]) -> Vec<u16> {
    if body.len() < 2 {
        return Vec::new();
    }
    let n = u16::from_be_bytes([body[0], body[1]]) as usize;
    body.get(2..2 + n)
        .unwrap_or(&[])
        .chunks_exact(2)
        .map(|c| u16::from_be_bytes([c[0], c[1]]))
        .collect()
}

fn parse_sigalgs(body: &[u8]) -> Vec<u16> {
    if body.len() < 2 {
        return Vec::new();
    }
    let n = u16::from_be_bytes([body[0], body[1]]) as usize;
    body.get(2..2 + n)
        .unwrap_or(&[])
        .chunks_exact(2)
        .map(|c| u16::from_be_bytes([c[0], c[1]]))
        .collect()
}

fn parse_versions(body: &[u8]) -> Vec<u16> {
    if body.is_empty() {
        return Vec::new();
    }
    let n = body[0] as usize;
    body.get(1..1 + n)
        .unwrap_or(&[])
        .chunks_exact(2)
        .map(|c| u16::from_be_bytes([c[0], c[1]]))
        .collect()
}

fn parse_keyshares(body: &[u8]) -> Vec<(u16, usize)> {
    let mut out = Vec::new();
    if body.len() < 2 {
        return out;
    }
    let total = u16::from_be_bytes([body[0], body[1]]) as usize;
    let mut at = 2;
    let end = (2 + total).min(body.len());
    while at + 4 <= end {
        let group = u16::from_be_bytes([body[at], body[at + 1]]);
        let n = u16::from_be_bytes([body[at + 2], body[at + 3]]) as usize;
        at += 4;
        out.push((group, n));
        at += n;
    }
    out
}

fn parse_sni(body: &[u8]) -> String {
    if body.len() < 5 {
        return String::new();
    }
    let n = u16::from_be_bytes([body[3], body[4]]) as usize;
    body.get(5..5 + n)
        .map(|b| String::from_utf8_lossy(b).into_owned())
        .unwrap_or_default()
}

fn dump_hello(h: &Hello) -> String {
    let mut s = String::new();
    let _ = writeln!(
        s,
        "record: type=0x{:02x} version=0x{:04x} len={}",
        h.record_type, h.record_version, h.record_len
    );
    let _ = writeln!(
        s,
        "handshake: type={} len={} legacy_version=0x{:04x}",
        h.handshake_type, h.handshake_len, h.legacy_version
    );
    let _ = writeln!(
        s,
        "random: {}",
        hex(&h.random)
    );
    let _ = writeln!(
        s,
        "session_id: len={} {}",
        h.session_id.len(),
        hex(&h.session_id)
    );
    let _ = writeln!(s, "ciphers: {} [{}]", h.ciphers.len(), csv_u16(&h.ciphers));
    let _ = writeln!(s, "compression: [{}]", hex(&h.comps));
    let _ = writeln!(s, "extensions: {} [{}]", h.exts.len(),
        h.exts.iter().map(|e| e.typ.to_string()).collect::<Vec<_>>().join(", "));
    for e in &h.exts {
        let detail = match e.typ {
            0 => format!("sni={}", parse_sni(&e.body)),
            10 => format!("groups=[{}]", csv_u16(&parse_groups(&e.body))),
            11 => format!("points=[{}]", hex(&e.body)),
            13 => format!("sigalgs=[{}]", csv_u16(&parse_sigalgs(&e.body))),
            16 => format!("alpn={:?}", parse_alpn(&e.body)),
            18 => format!("sct_len={}", e.body.len()),
            23 => format!("ems_len={}", e.body.len()),
            35 => format!("ticket_len={}", e.body.len()),
            43 => format!("versions=[{}]", csv_u16(&parse_versions(&e.body))),
            45 => format!("psk_modes=[{}]", hex(&e.body)),
            51 => format!(
                "keyshares=[{}]",
                parse_keyshares(&e.body)
                    .iter()
                    .map(|(g, n)| format!("{g}:{n}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
            5 => format!("status_request={}", hex(&e.body)),
            65281 => format!("reneg={}", hex(&e.body)),
            _ => format!("len={} {}", e.body.len(), hex(&e.body)),
        };
        let _ = writeln!(s, "  ext {} (0x{:04x}) {}: {}", e.typ, e.typ, e.body.len(), detail);
    }
    s
}

// ---------------------------------------------------------------------------
// Diff against the uTLS oracle.
// ---------------------------------------------------------------------------

fn static_payload_for(typ: u16) -> Option<Vec<u8>> {
    match typ {
        0 => Some(sni_payload()),
        23 => Some(Vec::new()),
        65281 => Some(vec![0]),
        10 => Some(groups_payload()),
        11 => Some(vec![1, 0]),
        35 => Some(Vec::new()),
        16 => Some(alpn_payload()),
        5 => Some(vec![1, 0, 0, 0, 0]),
        13 => Some(sigalgs_payload()),
        18 => Some(Vec::new()),
        45 => Some(vec![1, 1]),
        43 => Some(versions_payload()),
        _ => None,
    }
}

fn diff(ours: &Hello, oracle: &Hello) -> (bool, String) {
    let mut s = String::new();
    let mut ok = true;
    macro_rules! check {
        ($cond:expr, $($arg:tt)*) => {
            if $cond { let _ = writeln!(s, "OK   {}", format!($($arg)*)); }
            else { ok = false; let _ = writeln!(s, "DIFF {}", format!($($arg)*)); }
        };
    }
    check!(ours.record_type == oracle.record_type, "record type 0x{:02x} vs 0x{:02x}", ours.record_type, oracle.record_type);
    check!(ours.record_version == oracle.record_version, "record version 0x{:04x} vs 0x{:04x}", ours.record_version, oracle.record_version);
    check!(ours.record_len == oracle.record_len, "record_len field {} vs {}", ours.record_len, oracle.record_len);
    let total_ours = 5 + ours.record_len;
    let total_oracle = 5 + oracle.record_len;
    check!(total_ours == total_oracle, "total record bytes {} vs {}", total_ours, total_oracle);
    check!(ours.handshake_type == oracle.handshake_type, "handshake type {} vs {}", ours.handshake_type, oracle.handshake_type);
    check!(ours.legacy_version == oracle.legacy_version, "legacy_version 0x{:04x} vs 0x{:04x}", ours.legacy_version, oracle.legacy_version);
    check!(ours.session_id.len() == oracle.session_id.len(), "session_id len {} vs {}", ours.session_id.len(), oracle.session_id.len());
    check!(ours.ciphers == oracle.ciphers, "cipher list [{}] vs [{}]", csv_u16(&ours.ciphers), csv_u16(&oracle.ciphers));
    check!(ours.comps == oracle.comps, "compression [{}] vs [{}]", hex(&ours.comps), hex(&oracle.comps));
    let ours_types: Vec<u16> = ours.exts.iter().map(|e| e.typ).collect();
    let oracle_types: Vec<u16> = oracle.exts.iter().map(|e| e.typ).collect();
    check!(ours_types == oracle_types, "extension order [{}] vs [{}]",
        ours_types.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(","),
        oracle_types.iter().map(|x| x.to_string()).collect::<Vec<_>>().join(","));
    let ours_grease = ours_types.iter().any(|t| is_grease(*t))
        || ours.ciphers.iter().any(|c| is_grease(*c));
    let oracle_grease = oracle_types.iter().any(|t| is_grease(*t))
        || oracle.ciphers.iter().any(|c| is_grease(*c));
    check!(ours_grease == oracle_grease, "GREASE presence ours={} oracle={}", ours_grease, oracle_grease);

    for e in &ours.exts {
        let Some(o) = oracle.exts.iter().find(|x| x.typ == e.typ) else {
            continue;
        };
        match e.typ {
            51 => {
                let a = parse_keyshares(&e.body);
                let b = parse_keyshares(&o.body);
                check!(a == b, "key_share (group:len) ours={:?} oracle={:?}", a, b);
            }
            _ => {
                if let Some(want) = static_payload_for(e.typ) {
                    check!(e.body == want, "ext {} payload exact {} bytes", e.typ, want.len());
                    if e.body != o.body {
                        ok = false;
                        let _ = writeln!(s, "DIFF ext {} vs oracle: ours={} oracle={}", e.typ, hex(&e.body), hex(&o.body));
                    }
                } else {
                    check!(e.body == o.body, "ext {} body equal ({} vs {} bytes)", e.typ, e.body.len(), o.body.len());
                }
            }
        }
    }
    let _ = writeln!(s, "cipher bytes: {}", hex(&ours.ciphers.iter().flat_map(|c| c.to_be_bytes()).collect::<Vec<_>>()));
    let _ = writeln!(s, "GREASE: ours={} oracle={}", ours_grease, oracle_grease);
    (ok, s)
}

// ---------------------------------------------------------------------------

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let mut out = String::from("hello");
    let mut raw_mlkem = false;
    let mut diff_path: Option<String> = None;
    let mut live: Option<String> = None;
    let mut handshake_only = false;
    let mut i = 1;
    while i < args.len() {
        match args[i].as_str() {
            "--out" => {
                i += 1;
                out = args.get(i).cloned().unwrap_or(out);
            }
            "--raw-mlkem" => raw_mlkem = true,
            "--diff" => {
                i += 1;
                diff_path = args.get(i).cloned();
            }
            "--live" => {
                i += 1;
                live = args.get(i).cloned();
            }
            "--handshake-only" => handshake_only = true,
            other => {
                eprintln!("unknown arg {other}");
                std::process::exit(2);
            }
        }
        i += 1;
    }

    if let Some(proxy) = live {
        run_live(&proxy, handshake_only, raw_mlkem, &out);
        return;
    }

    // Fake server: accept one connection, read the ClientHello record, close.
    let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().unwrap();
    let server = std::thread::spawn(move || {
        let (mut sock, _) = listener.accept().expect("accept");
        let _ = sock.set_read_timeout(Some(Duration::from_secs(3)));
        let mut buf = Vec::new();
        let mut tmp = [0u8; 4096];
        loop {
            match sock.read(&mut tmp) {
                Ok(0) => break,
                Ok(n) => {
                    buf.extend_from_slice(&tmp[..n]);
                    if buf.len() >= 5 {
                        let want = 5 + u16::from_be_bytes([buf[3], buf[4]]) as usize;
                        if buf.len() >= want {
                            break;
                        }
                    }
                }
                Err(_) => break,
            }
        }
        buf
    });

    let capture = Arc::new(HelloCapture::default());
    let customizer = Arc::new(PlanCustomizer {
        raw_mlkem,
        capture: capture.clone(),
    });
    #[cfg(feature = "ring")]
    let provider = rustls::crypto::ring::default_provider();
    #[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let mut cfg = match rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
    {
        Ok(b) => b
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth(),
        Err(e) => {
            eprintln!("config error: {e}");
            std::process::exit(1);
        }
    };
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    cfg.client_hello_customizer = Some(customizer);

    let server_name = rustls::pki_types::ServerName::try_from(HOST.to_string()).expect("server name");
    let mut conn = match rustls::ClientConnection::new(Arc::new(cfg), server_name) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("PLAN/CONNECTION ERROR: {e}");
            std::process::exit(3);
        }
    };

    let mut tcp = TcpStream::connect(addr).expect("connect");
    let mut write_err = None;
    while conn.wants_write() {
        if let Err(e) = conn.write_tls(&mut tcp) {
            write_err = Some(e);
            break;
        }
    }
    drop(tcp);
    let record = server.join().unwrap();

    let handshake = capture.0.lock().unwrap().clone();
    let Some(handshake) = handshake else {
        eprintln!(
            "NO CAPTURE (write error: {:?}); record bytes read: {}",
            write_err,
            record.len()
        );
        if !record.is_empty() {
            std::fs::write(format!("{out}.record.bin"), &record).ok();
        }
        std::process::exit(4);
    };

    std::fs::write(format!("{out}.hello.bin"), &handshake).ok();
    std::fs::write(format!("{out}.record.bin"), &record).ok();
    let dump = match parse_hello(&record) {
        Ok(h) => dump_hello(&h),
        Err(e) => format!("record parse error: {e}\nraw={}\n", hex(&record)),
    };
    std::fs::write(format!("{out}.dump.txt"), &dump).ok();
    print!("{dump}");

    // The plan capture is the handshake message without the record header.
    if let Ok(h) = parse_hello(&record) {
        if h.handshake_len != handshake.len() {
            println!(
                "NOTE: plan capture handshake len {} != record handshake len {}",
                handshake.len(),
                h.handshake_len
            );
        }
    }

    if let Some(path) = diff_path {
        let oracle_hex = std::fs::read_to_string(&path).expect("read oracle");
        let oracle_bytes = match hex_decode(oracle_hex.trim()) {
            Ok(b) => b,
            Err(e) => {
                eprintln!("oracle decode: {e}");
                std::process::exit(5);
            }
        };
        let oracle = match parse_hello(&oracle_bytes) {
            Ok(h) => h,
            Err(e) => {
                eprintln!("oracle parse: {e}");
                std::process::exit(5);
            }
        };
        let (ok, report) = diff(&parse_hello(&record).unwrap(), &oracle);
        std::fs::write(format!("{out}.diff.txt"), &report).ok();
        print!("{report}");
        println!("VERDICT: {}", if ok { "MATCH" } else { "DIFF" });
        if !ok {
            std::process::exit(6);
        }
    }
}


// ---------------------------------------------------------------------------
// Live lane: one shaped handshake / POST through an HTTP CONNECT egress.
// ---------------------------------------------------------------------------

#[derive(Debug)]
struct NoVerify {
    algs: rustls::crypto::WebPkiSupportedAlgorithms,
}

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        // Spike-only: the free-tier gate is what is under test, not webpki.
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(message, cert, dss, &self.algs)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(message, cert, dss, &self.algs)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.algs.supported_schemes()
    }
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64
}

fn alnum14(seed: u64) -> String {
    const ALPHABET: &[u8] = b"0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz";
    let mut x = seed as u32;
    let mut out = String::with_capacity(14);
    for _ in 0..14 {
        x = x.wrapping_mul(1664525).wrapping_add(1013904223);
        out.push(ALPHABET[(x % 62) as usize] as char);
    }
    out
}

fn fnv32(s: &str) -> u32 {
    let mut h: u32 = 2166136261;
    for b in s.as_bytes() {
        h ^= *b as u32;
        h = h.wrapping_mul(16777619);
    }
    h
}

fn ses_id(now: u64, seed: &str) -> String {
    // Descending clock shape the 1.19.x TUI mints (opencode_headers.go).
    let v = ((0x1B000000000u64.wrapping_sub(now)) << 12) | 0xFFE;
    format!("ses_{:012x}{}", v & 0xFFFF_FFFF_FFFF, alnum14(fnv32(&format!("ses|{seed}|{now}")) as u64))
}

fn msg_id(ses: &str, now: u64) -> String {
    // Ascending clock shape of mintCLIID (opencode/1.19.6 Identifier).
    let h = fnv32(&format!("{ses}|{now}"));
    let counter = 1 + (h % 16) as u64;
    let value = now.wrapping_mul(0x1000).wrapping_add(counter);
    format!("msg_{:012x}{}", value & 0xFFFF_FFFF_FFFF, alnum14(h as u64 ^ now))
}

fn read_connect_reply(tcp: &mut TcpStream) -> Result<(), String> {
    let mut buf = Vec::new();
    let mut b = [0u8; 1];
    while !buf.ends_with(b"\r\n\r\n") {
        match tcp.read(&mut b) {
            Ok(0) => return Err("proxy closed during CONNECT".into()),
            Ok(_) => buf.push(b[0]),
            Err(e) => return Err(format!("proxy CONNECT read: {e}")),
        }
        if buf.len() > 8192 {
            return Err("proxy CONNECT reply too long".into());
        }
    }
    let text = String::from_utf8_lossy(&buf);
    let line = text.lines().next().unwrap_or("");
    if !line.contains(" 200") {
        return Err(format!("proxy CONNECT: {line}"));
    }
    Ok(())
}

fn run_live(proxy: &str, handshake_only: bool, raw_mlkem: bool, out: &str) {
    let capture = Arc::new(HelloCapture::default());
    let customizer = Arc::new(PlanCustomizer {
        raw_mlkem,
        capture: capture.clone(),
    });
    #[cfg(feature = "ring")]
    let provider = rustls::crypto::ring::default_provider();
    #[cfg(all(feature = "aws-lc-rs", not(feature = "ring")))]
    let provider = rustls::crypto::aws_lc_rs::default_provider();
    let algs = provider.signature_verification_algorithms;

    let mut cfg = match rustls::ClientConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&rustls::version::TLS13, &rustls::version::TLS12])
    {
        Ok(b) => b
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(NoVerify { algs }))
            .with_no_client_auth(),
        Err(e) => {
            eprintln!("config error: {e}");
            std::process::exit(1);
        }
    };
    cfg.alpn_protocols = vec![b"http/1.1".to_vec()];
    cfg.client_hello_customizer = Some(customizer);

    let mut tcp = match TcpStream::connect(proxy) {
        Ok(t) => t,
        Err(e) => {
            eprintln!("LIVE CONNECT {proxy}: {e}");
            std::process::exit(7);
        }
    };
    let _ = tcp.set_read_timeout(Some(Duration::from_secs(15)));
    let _ = tcp.set_write_timeout(Some(Duration::from_secs(15)));
    if let Err(e) = tcp.write_all(b"CONNECT opencode.ai:443 HTTP/1.1\r\nHost: opencode.ai:443\r\n\r\n") {
        eprintln!("LIVE CONNECT write: {e}");
        std::process::exit(7);
    }
    if let Err(e) = read_connect_reply(&mut tcp) {
        eprintln!("LIVE {e}");
        std::process::exit(7);
    }

    let server_name =
        rustls::pki_types::ServerName::try_from(HOST.to_string()).expect("server name");
    let mut conn = match rustls::ClientConnection::new(Arc::new(cfg), server_name) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("PLAN/CONNECTION ERROR: {e}");
            std::process::exit(3);
        }
    };
    // Drive the handshake explicitly: write the ClientHello, read the server
    // flight. No application data is requested until the handshake completes.
    let deadline = SystemTime::now() + Duration::from_secs(15);
    while conn.wants_write() {
        if let Err(e) = conn.write_tls(&mut tcp) {
            eprintln!("HANDSHAKE WRITE ERROR: {e}");
            dump_plan_hello(&capture, out);
            std::process::exit(8);
        }
    }
    while conn.is_handshaking() {
        if SystemTime::now() > deadline {
            eprintln!("HANDSHAKE TIMEOUT");
            dump_plan_hello(&capture, out);
            std::process::exit(8);
        }
        match conn.read_tls(&mut tcp) {
            Ok(0) => {
                eprintln!("HANDSHAKE EOF");
                dump_plan_hello(&capture, out);
                std::process::exit(8);
            }
            Ok(_) => {}
            Err(e) => {
                eprintln!("HANDSHAKE READ ERROR: {e}");
                dump_plan_hello(&capture, out);
                std::process::exit(8);
            }
        }
        if let Err(e) = conn.process_new_packets() {
            eprintln!("HANDSHAKE PROCESS ERROR: {e}");
            dump_plan_hello(&capture, out);
            std::process::exit(8);
        }
        while conn.wants_write() {
            let _ = conn.write_tls(&mut tcp);
        }
    }
    dump_plan_hello(&capture, out);
    println!(
        "TLS OK: version={:?} cipher={:?} alpn={:?}",
        conn.protocol_version(),
        conn.negotiated_cipher_suite(),
        conn.alpn_protocol()
    );
    let mut tls = rustls::Stream::new(&mut conn, &mut tcp);
    if handshake_only {
        return;
    }

    let now = now_ms();
    let ses = ses_id(now, proxy);
    let msg = msg_id(&ses, now);
    let ua = std::env::var("TLSALT_UA")
        .unwrap_or_else(|_| "opencode/1.19.6 ai-sdk/provider-utils/4.0.23 runtime/bun/1.4.4".into());
    let body = std::env::var("TLSALT_BODY").unwrap_or_else(|_| {
        r#"{"model":"deepseek-v4.1-flash-free","stream":true,"stream_options":{"include_usage":true},"max_tokens":8,"messages":[{"role":"system","content":"You are a title generator. You output ONLY a thread title. Nothing else."},{"role":"user","content":"ping"}]}"#.into()
    });
    let head = format!(
        "POST /inference/openai/v1/chat/completions HTTP/1.1\r\n\
         Host: opencode.ai\r\n\
         Authorization: Bearer public\r\n\
         Content-Type: application/json\r\n\
         User-Agent: {ua}\r\n\
         x-opencode-client: cli\r\n\
         x-opencode-project: global\r\n\
         x-opencode-request: {msg}\r\n\
         x-opencode-session: {ses}\r\n\
         x-opencode-session-id: {ses}\r\n\
         Connection: keep-alive\r\n\
         Accept: */*\r\n\
         Accept-Encoding: gzip, deflate, br, zstd\r\n\
         Content-Length: {}\r\n\r\n",
        body.len()
    );
    let request = format!("{head}{body}");
    println!(
        "POST lane={proxy} ses={ses} msg={msg} body_len={}",
        body.len()
    );
    if let Err(e) = tls.write_all(request.as_bytes()) {
        eprintln!("POST WRITE ERROR: {e}");
        std::process::exit(9);
    }
    let _ = tls.flush();

    let started = SystemTime::now();
    let mut resp = Vec::new();
    let mut buf = [0u8; 4096];
    loop {
        match tls.read(&mut buf) {
            Ok(0) => break,
            Ok(n) => {
                resp.extend_from_slice(&buf[..n]);
                if resp.len() >= 6000 {
                    break;
                }
            }
            Err(e) => {
                if resp.is_empty() {
                    eprintln!("RESPONSE READ ERROR: {e}");
                }
                break;
            }
        }
        if started.elapsed().unwrap_or_default() > Duration::from_secs(25) {
            break;
        }
    }
    let text = String::from_utf8_lossy(&resp);
    let status = text.lines().next().unwrap_or("<no response>").to_string();
    println!("STATUS: {status}");
    let body_at = text.find("\r\n\r\n").map(|i| i + 4).unwrap_or(0);
    let snippet: String = text[body_at..].chars().take(2000).collect();
    println!("BODY[{} bytes]: {}", resp.len().saturating_sub(body_at), snippet);
    std::fs::write(format!("{out}.response.txt"), &resp).ok();
}

fn dump_plan_hello(capture: &Arc<HelloCapture>, out: &str) {
    if let Some(hs) = capture.0.lock().unwrap().clone() {
        // Prepend the record header rustls uses for the first flight.
        let mut rec = Vec::with_capacity(5 + hs.len());
        rec.push(0x16);
        rec.extend_from_slice(&[0x03, 0x01]);
        rec.extend_from_slice(&(hs.len() as u16).to_be_bytes());
        rec.extend_from_slice(&hs);
        std::fs::write(format!("{out}.live-record.bin"), &rec).ok();
        if let Ok(h) = parse_hello(&rec) {
            let dump = dump_hello(&h);
            std::fs::write(format!("{out}.live-dump.txt"), &dump).ok();
            print!("{dump}");
        }
    }
}

fn hex_decode(s: &str) -> Result<Vec<u8>, String> {
    if s.len() % 2 != 0 {
        return Err("odd hex length".into());
    }
    let mut out = Vec::with_capacity(s.len() / 2);
    let b = s.as_bytes();
    for i in (0..b.len()).step_by(2) {
        let hi = (b[i] as char).to_digit(16).ok_or("bad hex")? as u8;
        let lo = (b[i + 1] as char).to_digit(16).ok_or("bad hex")? as u8;
        out.push((hi << 4) | lo);
    }
    Ok(out)
}
