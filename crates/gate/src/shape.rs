//! The measured opencode CLI ClientHello, expressed as a shaped-rustls plan.
//!
//! Transcribed from ai-router's `cliHelloSpec()` (MITM 2026-10-22) and the
//! standalone spike in `spikes/tls-alt`. Cipher order, extension order and
//! every compared extension body are wire-exact; key-share bytes remain the
//! provider's (aws-lc-rs generates the real X25519MLKEM768 share).

use std::sync::{Arc, Mutex};

use rustls::client::{
    CapturesClientHello, ClientHelloAdvertisedCipherSuites, ClientHelloAdvertisedSupportedGroups,
    ClientHelloAlpnProtocols, ClientHelloContext, ClientHelloCustomizer, ClientHelloExactExtension,
    ClientHelloExactExtensions, ClientHelloExtensionOrder, ClientHelloKeySharePlan,
    ClientHelloPlan, ClientHelloSupportedVersions,
};
use rustls::{CipherSuite, Error, NamedGroup, ProtocolVersion};

pub const CIPHERS: [u16; 17] = [
    4865, 4866, 4867, 49195, 49199, 49196, 49200, 52393, 52392, 49161, 49171, 49162, 49172, 156,
    157, 47, 53,
];

pub const GROUPS: [u16; 4] = [4588, 29, 23, 24]; // X25519MLKEM768, X25519, P-256, P-384

pub const SIGALGS: [u16; 11] = [
    0x0403, 0x0804, 0x0401, 0x0503, 0x0805, 0x0501, 0x0806, 0x0601, 0x0807, 0x0603, 0x0201,
];

/// Extension order as emitted by uTLS for this preset.
pub const EXTENSION_ORDER: [u16; 13] = [0, 23, 65281, 10, 11, 35, 16, 5, 13, 18, 51, 45, 43];

/// Optional byte-level capture of the encoded ClientHello handshake message.
#[derive(Debug, Default)]
pub struct HelloCapture(Mutex<Option<Vec<u8>>>);

impl HelloCapture {
    pub fn take(&self) -> Option<Vec<u8>> {
        self.0.lock().ok().and_then(|mut slot| slot.take())
    }
}

impl CapturesClientHello for HelloCapture {
    fn capture_client_hello(&self, bytes: &[u8]) -> Result<(), Error> {
        let mut slot = self
            .0
            .lock()
            .map_err(|_| Error::General("ClientHello capture lock poisoned".into()))?;
        *slot = Some(bytes.to_vec());
        Ok(())
    }
}

/// Shape profile for one SNI host.
#[derive(Debug)]
pub struct CliHelloCustomizer {
    host: String,
    capture: Option<Arc<HelloCapture>>,
}

impl CliHelloCustomizer {
    pub fn new(host: impl Into<String>) -> Self {
        Self {
            host: host.into(),
            capture: None,
        }
    }

    pub fn with_capture(host: impl Into<String>, capture: Arc<HelloCapture>) -> Self {
        Self {
            host: host.into(),
            capture: Some(capture),
        }
    }
}

impl ClientHelloCustomizer for CliHelloCustomizer {
    fn build_client_hello_plan(
        &self,
        _context: ClientHelloContext<'_>,
    ) -> Result<Option<ClientHelloPlan>, Error> {
        let order = ClientHelloExtensionOrder::try_from(EXTENSION_ORDER.to_vec())?;
        let advertised_ciphers = ClientHelloAdvertisedCipherSuites::try_from(ciphers())?;
        let advertised_groups = ClientHelloAdvertisedSupportedGroups::try_from(groups())?;
        let versions = ClientHelloSupportedVersions::try_from(vec![
            ProtocolVersion::TLSv1_3,
            ProtocolVersion::TLSv1_2,
        ])?;
        let alpn = ClientHelloAlpnProtocols::try_from(vec![b"http/1.1".to_vec()])?;
        let key_share = ClientHelloKeySharePlan::try_from(vec![
            NamedGroup::X25519MLKEM768,
            NamedGroup::X25519,
        ])?;

        let exact_exts = ClientHelloExactExtensions::try_from(vec![
            exact(0, &sni_payload(&self.host)),
            exact(23, &[]),                 // extended_master_secret
            exact(65281, &[0]),             // renegotiation_info (empty)
            exact(11, &[1, 0]),             // ec_point_formats: uncompressed
            exact(35, &[]),                 // session_ticket (request)
            exact(16, &alpn_payload()),     // ALPN http/1.1
            exact(5, &[1, 0, 0, 0, 0]),     // status_request (OCSP, empty)
            exact(13, &sigalgs_payload()),  // signature_algorithms
            exact(18, &[]),                 // signed_certificate_timestamp
            exact(45, &[1, 1]),             // psk_key_exchange_modes: psk_dhe_ke
            exact(43, &versions_payload()), // supported_versions
        ])?;

        let mut plan = ClientHelloPlan::new()
            .with_extension_order(order)
            .with_advertised_cipher_suites(advertised_ciphers)
            .with_advertised_supported_groups(advertised_groups)
            .with_supported_versions(versions)
            .with_alpn_protocols(alpn)
            .with_key_share_plan(key_share)
            .with_exact_extensions(exact_exts);
        if let Some(capture) = &self.capture {
            plan = plan.with_capture(capture.clone());
        }
        Ok(Some(plan))
    }
}

fn ciphers() -> Vec<CipherSuite> {
    CIPHERS.iter().map(|v| CipherSuite::from(*v)).collect()
}

fn groups() -> Vec<NamedGroup> {
    GROUPS.iter().map(|v| NamedGroup::from(*v)).collect()
}

fn exact(typ: u16, body: &[u8]) -> ClientHelloExactExtension {
    ClientHelloExactExtension::new(typ, body.to_vec()).expect("exact extension")
}

fn sni_payload(host: &str) -> Vec<u8> {
    let host = host.as_bytes();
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

fn sigalgs_payload() -> Vec<u8> {
    let mut v = Vec::with_capacity(2 + SIGALGS.len() * 2);
    v.extend_from_slice(&((SIGALGS.len() * 2) as u16).to_be_bytes());
    for s in SIGALGS {
        v.extend_from_slice(&s.to_be_bytes());
    }
    v
}

fn versions_payload() -> Vec<u8> {
    vec![4, 0x03, 0x04, 0x03, 0x03] // TLS 1.3, TLS 1.2
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Minimal ClientHello handshake parser: ciphers, extensions, SNI, ALPN.
    fn parse_hello(handshake: &[u8]) -> (Vec<u16>, Vec<u16>, String, Vec<String>) {
        assert_eq!(handshake[0], 1, "not a ClientHello");
        let body = &handshake[4..];
        let mut at = 2 + 32; // legacy_version + random
        let sid_len = body[at] as usize;
        at += 1 + sid_len;
        let cs_len = u16::from_be_bytes([body[at], body[at + 1]]) as usize;
        at += 2;
        let ciphers = body[at..at + cs_len]
            .as_chunks::<2>()
            .0
            .iter()
            .map(|c| u16::from_be_bytes(*c))
            .collect::<Vec<_>>();
        at += cs_len;
        let comp_len = body[at] as usize;
        at += 1 + comp_len;
        let ext_len = u16::from_be_bytes([body[at], body[at + 1]]) as usize;
        at += 2;
        let end = at + ext_len;
        let mut types = Vec::new();
        let mut sni = String::new();
        let mut alpn = Vec::new();
        while at < end {
            let typ = u16::from_be_bytes([body[at], body[at + 1]]);
            let len = u16::from_be_bytes([body[at + 2], body[at + 3]]) as usize;
            let ext = &body[at + 4..at + 4 + len];
            types.push(typ);
            if typ == 0 {
                let name_len = u16::from_be_bytes([ext[3], ext[4]]) as usize;
                sni = String::from_utf8(ext[5..5 + name_len].to_vec()).unwrap();
            }
            if typ == 16 {
                let mut p = 2;
                while p < ext.len() {
                    let n = ext[p] as usize;
                    alpn.push(String::from_utf8(ext[p + 1..p + 1 + n].to_vec()).unwrap());
                    p += 1 + n;
                }
            }
            at += 4 + len;
        }
        (ciphers, types, sni, alpn)
    }

    #[test]
    fn plan_is_the_measured_cli_hello() {
        // Drive the plan through a local acceptor: shaped-rustls only emits a
        // capture when it actually builds the hello, so this asserts the real
        // extension/cipher wire shape rather than the plan struct.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let capture = Arc::new(HelloCapture::default());
        let customizer = CliHelloCustomizer::with_capture("opencode.ai", capture.clone());
        let mut config = crate::transport::default_config().unwrap();
        config.client_hello_customizer = Some(Arc::new(customizer));

        let t = std::thread::spawn(move || {
            let (mut sock, _) = listener.accept().unwrap();
            let mut buf = [0u8; 4096];
            let _ = std::io::Read::read(&mut sock, &mut buf);
        });
        let sock = std::net::TcpStream::connect(addr).unwrap();
        let conn = rustls::ClientConnection::new(
            Arc::new(config),
            rustls::pki_types::ServerName::try_from("opencode.ai".to_string()).unwrap(),
        )
        .unwrap();
        let mut stream = rustls::StreamOwned::new(conn, sock);
        let _ = std::io::Write::write_all(&mut stream, b"x");
        t.join().unwrap();

        let hello = capture.take().expect("no ClientHello captured");
        let (ciphers, exts, sni, alpn) = parse_hello(&hello);
        assert_eq!(ciphers.len(), CIPHERS.len());
        assert_eq!(ciphers, CIPHERS.to_vec());
        assert_eq!(exts, EXTENSION_ORDER.to_vec());
        assert_eq!(sni, "opencode.ai");
        assert_eq!(alpn, vec!["http/1.1"]);
    }
}
