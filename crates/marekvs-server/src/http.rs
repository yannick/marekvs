//! Health/readiness probes + Prometheus exposition on :9121 (design/07).
//!
//! A deliberately tiny HTTP/1.1 responder — kubelet probes and Prometheus
//! scrapes are simple GETs; pulling in a web framework for four routes
//! would dominate the dependency tree of the whole server.
//!
//! Routes:
//!   GET /ready   → 200 while the node phase is Active|Leaving, else 503
//!   GET /alive   → 200 while shard threads answer within 500 ms, else 503
//!   GET|POST /drain   → set phase Leaving (preStop hook), 200
//!   GET|POST /undrain → Leaving → Active again (cancel a drain), 200
//!   GET /metrics → Prometheus text format
//!
//! `/drain` and `/undrain` change cluster state. `GET` stays accepted because
//! Kubernetes `httpGet` hooks (the operator's and the sample manifests'
//! preStop) can only issue GET. Set `MAREKVS_ADMIN_TOKEN` to require
//! `Authorization: Bearer <token>` on both; a hook then needs an `httpHeaders`
//! entry, or an `exec` hook using `POST`. The listener address is
//! `MAREKVS_METRICS_ADDR`.

use std::sync::Arc;
use std::time::Duration;

use marekvs_cluster::{Cluster, NodePhase};
use marekvs_engine::Engine;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

/// Largest request head we read (request line + headers).
const MAX_HEAD: usize = 8 * 1024;

/// A parsed HTTP request head.
#[derive(Debug, PartialEq, Eq)]
struct Request {
    method: String,
    path: String,
    authorization: Option<String>,
}

/// Parse the request line and the `Authorization` header from a request head.
fn parse_request(head: &str) -> Option<Request> {
    let mut lines = head.split("\r\n");
    let mut first = lines.next()?.split_whitespace();
    let method = first.next()?.to_string();
    let target = first.next()?;
    let path = target.split('?').next().unwrap_or("/").to_string();
    let authorization = lines
        .take_while(|l| !l.is_empty())
        .filter_map(|l| l.split_once(':'))
        .find(|(k, _)| k.trim().eq_ignore_ascii_case("authorization"))
        .map(|(_, v)| v.trim().to_string());
    Some(Request {
        method,
        path,
        authorization,
    })
}

/// Constant-time equality (no early exit on the first differing byte).
fn ct_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// Whether `req` may change cluster state. `token` is `MAREKVS_ADMIN_TOKEN`.
fn authorize_admin(req: &Request, token: Option<&str>) -> Result<(), (&'static str, &'static str)> {
    if req.method != "GET" && req.method != "POST" {
        return Err(("405 Method Not Allowed", "use POST\n"));
    }
    let Some(token) = token else {
        return Ok(());
    };
    let presented = req
        .authorization
        .as_deref()
        .and_then(|v| v.strip_prefix("Bearer "))
        .unwrap_or("");
    if ct_eq(presented.trim().as_bytes(), token.as_bytes()) {
        Ok(())
    } else {
        Err(("401 Unauthorized", "unauthorized\n"))
    }
}

/// The admin token from `MAREKVS_ADMIN_TOKEN` (empty = unset).
fn admin_token() -> Option<String> {
    std::env::var("MAREKVS_ADMIN_TOKEN")
        .ok()
        .filter(|t| !t.is_empty())
}

/// Read until the end of the request head (or the size/time cap).
async fn read_head(socket: &mut TcpStream) -> anyhow::Result<String> {
    let mut head = Vec::with_capacity(512);
    let mut buf = [0u8; 1024];
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let n = socket.read(&mut buf).await?;
            if n == 0 {
                break;
            }
            head.extend_from_slice(&buf[..n]);
            if head.windows(4).any(|w| w == b"\r\n\r\n") || head.len() >= MAX_HEAD {
                break;
            }
        }
        Ok::<(), std::io::Error>(())
    })
    .await??;
    Ok(String::from_utf8_lossy(&head).into_owned())
}

pub async fn serve(
    listener: TcpListener,
    engine: Arc<Engine>,
    cluster: Arc<Cluster>,
) -> anyhow::Result<()> {
    loop {
        let (socket, _) = crate::client::accept_retry(&listener, "http").await;
        let engine = engine.clone();
        let cluster = cluster.clone();
        tokio::spawn(async move {
            let _ = handle(socket, engine, cluster).await;
        });
    }
}

async fn handle(
    mut socket: TcpStream,
    engine: Arc<Engine>,
    cluster: Arc<Cluster>,
) -> anyhow::Result<()> {
    let head = read_head(&mut socket).await?;
    let req = parse_request(&head).unwrap_or(Request {
        method: String::new(),
        path: "/".into(),
        authorization: None,
    });
    let path = req.path.as_str();

    let (status, content_type, body): (&str, &str, String) = match path {
        "/metrics" => (
            "200 OK",
            "text/plain; version=0.0.4",
            engine.metrics.render(
                engine.started_at_ms,
                engine.clients.load(std::sync::atomic::Ordering::Relaxed),
            ),
        ),
        "/ready" => {
            // Ready = this node's phase, as visible in its own gossip view.
            let phase = cluster
                .view()
                .members
                .iter()
                .find(|m| m.node == cluster.self_id)
                .map(|m| m.phase);
            match phase {
                Some(NodePhase::Active) | Some(NodePhase::Leaving) => {
                    ("200 OK", "text/plain", "ready\n".into())
                }
                other => (
                    "503 Service Unavailable",
                    "text/plain",
                    format!("not ready: {other:?}\n"),
                ),
            }
        }
        "/alive" => {
            // Liveness = a shard thread answers a no-op within 500 ms.
            let probe = engine.store.run(0, |_ctx| ());
            match tokio::time::timeout(Duration::from_millis(500), probe).await {
                Ok(()) => ("200 OK", "text/plain", "alive\n".into()),
                Err(_) => (
                    "503 Service Unavailable",
                    "text/plain",
                    "shard threads unresponsive\n".into(),
                ),
            }
        }
        "/drain" | "/undrain" => match authorize_admin(&req, admin_token().as_deref()) {
            Err((status, msg)) => (status, "text/plain", msg.into()),
            Ok(()) if path == "/drain" => {
                tracing::info!(method = %req.method, "drain requested via HTTP (preStop)");
                cluster.set_phase(NodePhase::Leaving).await;
                ("200 OK", "text/plain", "draining\n".into())
            }
            Ok(()) => {
                // Only a drain that is still just a phase flag can be undone;
                // once shutdown began the node is on its way out.
                let shutting_down = engine
                    .shutting_down
                    .load(std::sync::atomic::Ordering::Relaxed);
                if cluster.phase() == NodePhase::Leaving && !shutting_down {
                    tracing::info!("undrain requested via HTTP: back to Active");
                    cluster.set_phase(NodePhase::Active).await;
                    ("200 OK", "text/plain", "active\n".into())
                } else {
                    (
                        "409 Conflict",
                        "text/plain",
                        "not draining, or shutting down\n".into(),
                    )
                }
            }
        },
        _ => ("404 Not Found", "text/plain", "not found\n".into()),
    };

    let response = format!(
        "HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    socket.write_all(response.as_bytes()).await?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn req(method: &str, auth: Option<&str>) -> Request {
        Request {
            method: method.into(),
            path: "/drain".into(),
            authorization: auth.map(Into::into),
        }
    }

    #[test]
    fn parses_request_line_and_authorization() {
        let r = parse_request(
            "POST /drain?x=1 HTTP/1.1\r\nHost: a\r\nauthorization:  Bearer s3\r\n\r\n",
        )
        .unwrap();
        assert_eq!(r, req("POST", Some("Bearer s3")));
        let r = parse_request("GET /metrics HTTP/1.1\r\n\r\n").unwrap();
        assert_eq!((r.method.as_str(), r.path.as_str()), ("GET", "/metrics"));
        assert_eq!(r.authorization, None);
        // Headers after the blank line belong to the body, not the head.
        let r = parse_request("GET / HTTP/1.1\r\n\r\nAuthorization: Bearer x").unwrap();
        assert_eq!(r.authorization, None);
    }

    #[test]
    fn without_token_get_and_post_are_allowed() {
        assert!(authorize_admin(&req("GET", None), None).is_ok());
        assert!(authorize_admin(&req("POST", None), None).is_ok());
        assert_eq!(
            authorize_admin(&req("DELETE", None), None).unwrap_err().0,
            "405 Method Not Allowed"
        );
    }

    #[test]
    fn token_is_required_when_configured() {
        let t = Some("s3cret");
        assert!(authorize_admin(&req("POST", Some("Bearer s3cret")), t).is_ok());
        assert!(authorize_admin(&req("GET", Some("Bearer s3cret")), t).is_ok());
        for bad in [None, Some("Bearer wrong"), Some("s3cret"), Some("Bearer ")] {
            assert_eq!(
                authorize_admin(&req("POST", bad), t).unwrap_err().0,
                "401 Unauthorized",
                "{bad:?}"
            );
        }
    }

    #[test]
    fn ct_eq_compares_whole_values() {
        assert!(ct_eq(b"abc", b"abc"));
        assert!(!ct_eq(b"abc", b"abd"));
        assert!(!ct_eq(b"abc", b"abcd"));
    }
}
