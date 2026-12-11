//! Ordered, case-preserving HTTP/1.1 header block.
//!
//! The opencode gate compares the request head as bytes: the official CLI's
//! header SET with a different order or case is a different fingerprint. A
//! `HashMap` cannot represent that, so the block is a `Vec` in wire order and
//! every name keeps the exact bytes the caller supplied.

use std::io;

/// One header field in wire order, with its original name case.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Header {
    pub name: String,
    pub value: String,
}

/// A header block that preserves insertion order and name case.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Headers {
    fields: Vec<Header>,
}

impl Headers {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            fields: Vec::with_capacity(capacity),
        }
    }

    /// Append a field, keeping `name` exactly as given.
    pub fn push(&mut self, name: impl Into<String>, value: impl Into<String>) {
        self.fields.push(Header {
            name: name.into(),
            value: value.into(),
        });
    }

    /// Replace the first case-insensitive match in place (same position and
    /// same name spelling) or append when the field is absent.
    pub fn set(&mut self, name: impl Into<String>, value: impl Into<String>) {
        let name = name.into();
        let value = value.into();
        if let Some(field) = self
            .fields
            .iter_mut()
            .find(|f| f.name.eq_ignore_ascii_case(&name))
        {
            field.value = value;
            return;
        }
        self.fields.push(Header { name, value });
    }

    /// Case-insensitive lookup of the first matching field.
    pub fn get(&self, name: &str) -> Option<&str> {
        self.fields
            .iter()
            .find(|f| f.name.eq_ignore_ascii_case(name))
            .map(|f| f.value.as_str())
    }

    /// All values of a repeated field, in wire order.
    pub fn get_all<'a>(&'a self, name: &'a str) -> impl Iterator<Item = &'a str> + 'a {
        self.fields
            .iter()
            .filter(move |f| f.name.eq_ignore_ascii_case(name))
            .map(|f| f.value.as_str())
    }

    /// Remove every case-insensitive match. Returns whether anything was
    /// removed.
    pub fn remove(&mut self, name: &str) -> bool {
        let before = self.fields.len();
        self.fields.retain(|f| !f.name.eq_ignore_ascii_case(name));
        self.fields.len() != before
    }

    /// Does a comma-separated field contain `token` (ASCII case-insensitive)?
    pub fn contains_token(&self, name: &str, token: &str) -> bool {
        self.get_all(name).any(|v| {
            v.split(',')
                .any(|part| part.trim().eq_ignore_ascii_case(token))
        })
    }

    pub fn iter(&self) -> impl Iterator<Item = &Header> {
        self.fields.iter()
    }

    pub fn len(&self) -> usize {
        self.fields.len()
    }

    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    pub fn into_vec(self) -> Vec<Header> {
        self.fields
    }

    /// Serialize the header fields (no request line, no terminating blank
    /// line) exactly in insertion order and case.
    pub fn write_fields(&self, out: &mut Vec<u8>) -> io::Result<()> {
        for field in &self.fields {
            validate_field(&field.name, &field.value)?;
            out.extend_from_slice(field.name.as_bytes());
            out.extend_from_slice(b": ");
            out.extend_from_slice(field.value.as_bytes());
            out.extend_from_slice(b"\r\n");
        }
        Ok(())
    }

    fn from_wire_line(line: &[u8]) -> io::Result<Header> {
        let colon = line
            .iter()
            .position(|&b| b == b':')
            .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "header line without ':'"))?;
        let (raw_name, raw_value) = line.split_at(colon);
        if raw_name.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "empty header name",
            ));
        }
        if raw_name
            .iter()
            .any(|&b| b <= b' ' || b == b':' || b == 0x7f)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "invalid byte in header name",
            ));
        }
        let name = std::str::from_utf8(raw_name)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 header name"))?
            .to_string();
        // OWS around the value is not part of the field value (RFC 9110).
        let value = trim_ows(&raw_value[1..]);
        let value = std::str::from_utf8(value)
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "non-UTF-8 header value"))?
            .to_string();
        Ok(Header { name, value })
    }
}

fn trim_ows(mut b: &[u8]) -> &[u8] {
    while let [first, rest @ ..] = b {
        if *first == b' ' || *first == b'\t' {
            b = rest;
        } else {
            break;
        }
    }
    while let [rest @ .., last] = b {
        if *last == b' ' || *last == b'\t' || *last == b'\r' {
            b = rest;
        } else {
            break;
        }
    }
    b
}

fn validate_field(name: &str, value: &str) -> io::Result<()> {
    if name.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "empty header name",
        ));
    }
    if name.bytes().any(|b| b <= b' ' || b == b':' || b == 0x7f) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid byte in header name",
        ));
    }
    if value.bytes().any(|b| b == b'\r' || b == b'\n' || b == 0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "header value contains a control byte",
        ));
    }
    Ok(())
}

/// Parse the header block of a response head. `lines` are the raw lines after
/// the status line, without their CRLF.
pub(crate) fn parse_header_lines<'a>(lines: impl Iterator<Item = &'a [u8]>) -> io::Result<Headers> {
    let mut headers = Headers::new();
    for line in lines {
        if line.is_empty() {
            continue;
        }
        headers.fields.push(Headers::from_wire_line(line)?);
    }
    Ok(headers)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exact_order_and_case() {
        let mut h = Headers::new();
        h.push("Host", "opencode.ai");
        h.push("Authorization", "Bearer public");
        h.push("x-opencode-client", "cli");
        h.push("Accept", "*/*");
        h.push("Content-Length", "2");

        let mut out = Vec::new();
        h.write_fields(&mut out).unwrap();
        assert_eq!(
            std::str::from_utf8(&out).unwrap(),
            "Host: opencode.ai\r\nAuthorization: Bearer public\r\nx-opencode-client: cli\r\nAccept: */*\r\nContent-Length: 2\r\n"
        );
    }

    #[test]
    fn set_keeps_position_and_original_case() {
        let mut h = Headers::new();
        h.push("Host", "a");
        h.push("User-Agent", "old");
        h.set("user-agent", "new");
        h.set("Accept-Encoding", "gzip");

        let rendered: String = h
            .iter()
            .map(|f| format!("{}={};", f.name, f.value))
            .collect();
        assert_eq!(rendered, "Host=a;User-Agent=new;Accept-Encoding=gzip;");
    }

    #[test]
    fn lookup_is_case_insensitive_and_tokens_are_split() {
        let mut h = Headers::new();
        h.push("Transfer-Encoding", "gzip, chunked");
        h.push("X-Dup", "1");
        h.push("x-dup", "2");
        assert_eq!(h.get("transfer-encoding"), Some("gzip, chunked"));
        assert!(h.contains_token("TRANSFER-ENCODING", "chunked"));
        assert!(!h.contains_token("transfer-encoding", "br"));
        assert_eq!(h.get_all("X-DUP").collect::<Vec<_>>(), vec!["1", "2"]);
    }

    #[test]
    fn control_bytes_are_rejected() {
        let mut h = Headers::new();
        h.push("X-Test", "ok\r\nInjected: yes");
        let mut out = Vec::new();
        assert!(h.write_fields(&mut out).is_err());
    }
}
