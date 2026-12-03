// SPDX-License-Identifier: LGPL-2.1-or-later

//! Client-side API key support: the key is obtained out of band (see
//! `varlink-httpd gen-api-key`) and simply attached as
//! `Authorization: Bearer <key>`.

use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use futures_util::future::LocalBoxFuture;
use log::{debug, warn};

use varlink_http_core::secret_file::{SecretAccess, read_secret_file};

use crate::WebSocket;
use crate::client::Auth;
use crate::client_auth::ClientAuth;
use crate::transport::Transport;

/// Environment variable carrying the API key itself (not a path, unlike
/// `VARLINK_SSH_KEY`); surrounding whitespace is trimmed so a key piped in
/// with a trailing newline still works.
const VARLINK_API_KEY_ENV: &str = "VARLINK_API_KEY";

const API_KEY_FILE: &str = "api-key";

fn api_key_path() -> Option<PathBuf> {
    crate::config_dir()
        .map(|dir| dir.join(API_KEY_FILE))
        .filter(|path| path.exists())
}

/// Trimmed so a trailing newline works; an empty file is unset, not an empty
/// key.
fn key_from_file(path: &Path) -> Result<Option<String>> {
    let key = read_secret_file(path, SecretAccess::OwnerAndGroup)?;
    let key = key.trim();
    Ok((!key.is_empty()).then(|| key.to_string()))
}

/// Returns the API key from the environment or the config file, and
/// whether it came from the file.
fn api_key() -> Result<Option<(String, bool)>> {
    // the environment wins over the file, so a one-off key can override
    // the configured one without editing it away
    if let Ok(key) = std::env::var(VARLINK_API_KEY_ENV) {
        let key = key.trim();
        if !key.is_empty() {
            debug!("API key auth: using the key from {VARLINK_API_KEY_ENV}");
            return Ok(Some((key.to_string(), false)));
        }
    }
    let Some(path) = api_key_path() else {
        return Ok(None);
    };
    let key = key_from_file(&path)?;
    if key.is_some() {
        debug!("API key auth: using the key from {}", path.display());
    }
    Ok(key.map(|key| (key, true)))
}

pub(crate) struct ApiKeyBearer {
    key: String,
    transport: Transport,
    /// Whether the key came from the config file rather than from the
    /// environment or the caller.
    from_file: bool,
}

/// The key from `VARLINK_API_KEY` or the `api-key` config file, if any.
///
/// # Errors
/// Returns an error if the file exists but cannot be used, e.g. because it
/// is readable by others.
pub(crate) fn auth_from_env() -> Result<Option<(Auth, bool)>> {
    Ok(api_key()?.map(|(key, from_file)| (Auth::ApiKey(key), from_file)))
}

impl ApiKeyBearer {
    pub(crate) fn new(key: String, transport: Transport, from_file: bool) -> Self {
        Self {
            key,
            transport,
            from_file,
        }
    }

    /// One credential only, so unlike the SSH method there is nothing to
    /// retry.
    async fn connect_with_key(&self, url: &str) -> Result<Option<WebSocket>> {
        let (stream, mut request, tcb) = self.transport.connect(url).await?;
        // decided on the connection, not on the URL: the scheme is not
        // what the transport goes by, and a bearer key in the clear is the
        // key for whoever reads the wire. Nothing has been sent yet.
        if tcb.is_none() {
            if !self.from_file {
                bail!("an API key is set but {url} is not TLS, API key auth needs TLS");
            }
            warn!("{url} is not TLS, not sending the API key from the config file");
            return Ok(None);
        }
        let mut value: http::HeaderValue = format!("Bearer {}", self.key)
            .parse()
            .context("the API key is not a valid HTTP header value")?;
        value.set_sensitive(true);
        request.headers_mut().insert("Authorization", value);
        let ws = crate::ws_upgrade(request, stream, tcb.is_some()).await?;
        Ok(Some(ws))
    }
}

impl ClientAuth for ApiKeyBearer {
    fn name(&self) -> &'static str {
        "API key auth (VARLINK_API_KEY or the api-key config file)"
    }

    fn configured(&self) -> bool {
        true
    }

    fn connect<'a>(&'a self, url: &'a str) -> LocalBoxFuture<'a, Result<Option<WebSocket>>> {
        Box::pin(self.connect_with_key(url))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn write_fake_key(path: &Path, content: &str, mode: u32) {
        std::fs::write(path, content).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    #[test]
    fn test_key_from_file_trims_and_treats_empty_as_unset() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(API_KEY_FILE);

        write_fake_key(&path, "vhb_abc\n", 0o600);
        assert_eq!(key_from_file(&path).unwrap().as_deref(), Some("vhb_abc"));

        write_fake_key(&path, "  \n\t ", 0o600);
        assert_eq!(
            key_from_file(&path).unwrap(),
            None,
            "a whitespace-only file must not become an empty bearer key"
        );
    }

    #[test]
    fn test_key_from_file_refuses_world_readable_but_allows_group() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(API_KEY_FILE);

        write_fake_key(&path, "vhb_abc\n", 0o644);
        let err = format!("{:#}", key_from_file(&path).unwrap_err());
        assert!(err.contains("0644"), "{err}");

        // a root-owned /etc copy shared with a group is a supported setup
        write_fake_key(&path, "vhb_abc\n", 0o640);
        assert_eq!(key_from_file(&path).unwrap().as_deref(), Some("vhb_abc"));
    }

    /// Starts a plain TCP server that returns everything it was sent
    /// once the client hangs up.
    async fn plain_server() -> (String, tokio::task::JoinHandle<Vec<u8>>) {
        use tokio::io::AsyncReadExt as _;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut buf = Vec::new();
            conn.read_to_end(&mut buf).await.unwrap();
            buf
        });
        (addr.to_string(), seen)
    }

    /// Checks that the key stays in the client when the connection turns
    /// out to have no TLS, whatever the URL said.
    #[tokio::test]
    async fn test_api_key_is_not_sent_over_a_plain_transport() {
        for scheme in ["ws", "HTTPS"] {
            let (addr, seen) = plain_server().await;
            let bearer = ApiKeyBearer::new("vhb_secret".into(), Transport::default(), false);
            let url = format!("{scheme}://{addr}/");
            let err = bearer
                .connect_with_key(&url)
                .await
                .err()
                .expect("a plain transport must be refused");
            assert!(format!("{err:#}").contains("not TLS"), "{url}: {err:#}");
            assert!(seen.await.unwrap().is_empty(), "{url}: bytes were sent");
        }

        let (addr, seen) = plain_server().await;
        let bearer = ApiKeyBearer::new("vhb_secret".into(), Transport::default(), true);
        let ws = bearer
            .connect_with_key(&format!("ws://{addr}/"))
            .await
            .unwrap();
        assert!(
            ws.is_none(),
            "a key from the config file is skipped, not sent"
        );
        assert!(seen.await.unwrap().is_empty(), "bytes were sent");
    }

    #[test]
    fn test_key_from_file_reports_the_path_on_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing");
        let err = format!("{:#}", key_from_file(&path).unwrap_err());
        assert!(err.contains(&path.display().to_string()), "{err}");
    }
}
