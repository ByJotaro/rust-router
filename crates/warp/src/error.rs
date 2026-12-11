//! Error types shared by registration, transport and the lane fronts.

use std::io;

/// Everything rr-warp can fail with.
#[derive(Debug, thiserror::Error)]
pub enum WarpError {
    #[error("account: {0}")]
    Account(String),
    #[error("registration: {0}")]
    Registration(String),
    #[error("identity: {0}")]
    Identity(String),
    #[error("endpoint: {0}")]
    Endpoint(String),
    #[error("transport: {0}")]
    Transport(String),
    #[error("handshake timed out after {0:?}")]
    HandshakeTimeout(std::time::Duration),
    #[error("tunnel error: {0}")]
    Tunnel(String),
    #[error("netstack: {0}")]
    Stack(String),
    #[error("dial to {addr}: {source}")]
    Dial {
        addr: String,
        #[source]
        source: io::Error,
    },
    #[error("proxy front: {0}")]
    Front(String),
    #[error("probe: {0}")]
    Probe(String),
    #[error("lane is stopped")]
    Stopped,
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub type Result<T, E = WarpError> = std::result::Result<T, E>;

impl WarpError {
    /// Convert to the string form the synchronous pool driver contract uses.
    pub fn into_message(self) -> String {
        self.to_string()
    }
}

impl From<WarpError> for String {
    fn from(value: WarpError) -> Self {
        value.into_message()
    }
}

impl From<String> for WarpError {
    fn from(value: String) -> Self {
        WarpError::Stack(value)
    }
}
