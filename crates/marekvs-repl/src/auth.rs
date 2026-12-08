//! Opt-in mesh peer authentication (`MAREKVS_CLUSTER_SECRET`).
//!
//! Without it any host that can reach the mesh port can say `Hello` as any
//! node id and then inject `Repl`/`RepairOps` writes or provoke deletes. With
//! a shared secret configured, every connection runs a mutual
//! challenge-response before a single frame reaches the engine:
//!
//! ```text
//! dialer                                    acceptor
//!   Hello, AuthChallenge(nd)  ───────────▶
//!                             ◀───────────  Hello, AuthChallenge(na),
//!                                           AuthProof(HMAC(secret, ACCEPTOR | nd | na | ids | kind))
//!   AuthProof(HMAC(secret, DIALER | …)) ───▶
//! ```
//!
//! Both nonces are fresh per connection, each proof covers both nonces, both
//! node ids and the connection kind, and carries the prover's role, so a proof
//! cannot be replayed on another connection, reflected back at its sender, or
//! moved between node ids.
//!
//! What this is not: it authenticates the peer at connect time only. The
//! stream afterwards is neither encrypted nor integrity-protected, so an
//! on-path attacker can still tamper with it; use a network policy or an
//! encrypted overlay for that.

use hmac::{Hmac, Mac};
use marekvs_core::NodeId;
use marekvs_proto::ConnKind;
use sha2::Sha256;

type HmacSha256 = Hmac<Sha256>;

pub const NONCE_LEN: usize = 32;
pub type Nonce = [u8; NONCE_LEN];
pub type Tag = [u8; 32];

/// Environment variable holding the shared secret.
pub const SECRET_ENV: &str = "MAREKVS_CLUSTER_SECRET";

/// Domain separation: a MAC made for another purpose with the same secret
/// (or another protocol version) never verifies here.
const LABEL: &[u8] = b"marekvs-mesh-auth/v1";

/// Who produced a proof. Part of the MACed data so the acceptor's proof
/// cannot be echoed back as the dialer's.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Role {
    Dialer,
    Acceptor,
}

#[derive(Clone)]
pub struct ClusterSecret(Vec<u8>);

impl std::fmt::Debug for ClusterSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("ClusterSecret(<redacted>)")
    }
}

impl ClusterSecret {
    pub fn new(secret: impl Into<Vec<u8>>) -> Option<Self> {
        let s = secret.into();
        (!s.is_empty()).then_some(Self(s))
    }

    /// `MAREKVS_CLUSTER_SECRET`; unset or empty means authentication is off.
    pub fn from_env() -> Option<Self> {
        Self::new(std::env::var(SECRET_ENV).ok()?.into_bytes())
    }

    fn mac(&self, role: Role, x: &Exchange) -> HmacSha256 {
        let mut m = HmacSha256::new_from_slice(&self.0).expect("HMAC accepts any key length");
        m.update(LABEL);
        m.update(&[match role {
            Role::Dialer => 1,
            Role::Acceptor => 2,
        }]);
        m.update(&x.dialer.to_be_bytes());
        m.update(&x.acceptor.to_be_bytes());
        m.update(&[match x.kind {
            ConnKind::Ctl => 1,
            ConnKind::Bulk => 2,
        }]);
        m.update(&x.dialer_nonce);
        m.update(&x.acceptor_nonce);
        m
    }

    pub fn proof(&self, role: Role, x: &Exchange) -> Tag {
        self.mac(role, x).finalize().into_bytes().into()
    }

    /// Constant-time check of a peer's proof.
    pub fn verify(&self, role: Role, x: &Exchange, proof: &Tag) -> bool {
        self.mac(role, x).verify_slice(proof).is_ok()
    }
}

/// Everything one handshake binds a proof to.
#[derive(Clone, Debug)]
pub struct Exchange {
    pub dialer: NodeId,
    pub acceptor: NodeId,
    pub kind: ConnKind,
    pub dialer_nonce: Nonce,
    pub acceptor_nonce: Nonce,
}

/// A fresh random nonce from the OS.
pub fn nonce() -> Nonce {
    let mut n = [0u8; NONCE_LEN];
    getrandom::fill(&mut n).expect("OS randomness is available");
    n
}

#[cfg(test)]
mod tests {
    use super::*;

    fn secret(s: &str) -> ClusterSecret {
        ClusterSecret::new(s.as_bytes()).unwrap()
    }

    #[test]
    fn empty_secret_means_off() {
        assert!(ClusterSecret::new(Vec::new()).is_none());
    }

    #[test]
    fn proof_verifies_only_for_the_same_everything() {
        let s = secret("hunter2");
        let x = Exchange {
            dialer: 1,
            acceptor: 2,
            kind: ConnKind::Ctl,
            dialer_nonce: nonce(),
            acceptor_nonce: nonce(),
        };
        let p = s.proof(Role::Acceptor, &x);
        assert!(s.verify(Role::Acceptor, &x, &p));
        // wrong secret
        assert!(!secret("hunter3").verify(Role::Acceptor, &x, &p));
        // reflected as the other role
        assert!(!s.verify(Role::Dialer, &x, &p));
        // a different node id, kind, or nonce
        let mut y = x.clone();
        y.dialer = 3;
        assert!(!s.verify(Role::Acceptor, &y, &p));
        let mut y = x.clone();
        y.acceptor = 3;
        assert!(!s.verify(Role::Acceptor, &y, &p));
        let mut y = x.clone();
        y.kind = ConnKind::Bulk;
        assert!(!s.verify(Role::Acceptor, &y, &p));
        let mut y = x.clone();
        y.dialer_nonce = nonce();
        assert!(!s.verify(Role::Acceptor, &y, &p));
        let mut y = x.clone();
        y.acceptor_nonce = nonce();
        assert!(!s.verify(Role::Acceptor, &y, &p));
        // swapped nonces
        let mut y = x.clone();
        std::mem::swap(&mut y.dialer_nonce, &mut y.acceptor_nonce);
        assert!(!s.verify(Role::Acceptor, &y, &p));
    }

    #[test]
    fn nonces_are_fresh() {
        assert_ne!(nonce(), nonce());
    }

    #[test]
    fn debug_never_prints_the_secret() {
        assert!(!format!("{:?}", secret("hunter2")).contains("hunter2"));
    }
}
