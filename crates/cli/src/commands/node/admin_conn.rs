//! The CLI's connection to a node's admin RPC, with the token the RPC asks
//! for.
//!
//! The token comes from [`TOKEN_ENV`], or from the file the node writes in
//! its data directory at each start ([`decdn_common::admin_token`]). A token
//! that cannot be found does not stop a command: it dials without one, so a
//! node that is not running still reads as a refused connection. Only a `401`
//! brings up what is wrong with the token ([`AdminConn::error`]).

use std::ffi::OsString;
use std::io;
use std::net::Ipv4Addr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::Context as _;
use decdn_common::admin_token::{AdminToken, TOKEN_HEADER};
use decdn_common::cli;
use decdn_common::cli::common::expand_tilde;
use jsonrpsee::core::client::Error as JsonRpcClientError;
use jsonrpsee_http_client::transport::Error as TransportError;
use jsonrpsee_http_client::{HeaderMap, HeaderValue, HttpClient, HttpClientBuilder};

use super::{is_connection_refused, resolve_admin_url};
use crate::commands::chain_ctx;
use crate::commands::seat::one_line;

/// The env var that holds the token itself, for a CLI that cannot read the
/// node's data directory: one that reaches the admin port through a tunnel or
/// a port-forward.
const TOKEN_ENV: &str = "DECDN_ADMIN_TOKEN";

/// The env var that names the daemon's data directory, as `decdn-node run`
/// reads it.
const DATA_DIR_ENV: &str = "DECDN_DATA_DIR";

/// Where the token comes from.
#[derive(Debug, Clone)]
pub(crate) enum TokenSource {
    /// [`TOKEN_ENV`] is set. `None` when it does not hold a token.
    Env(Option<AdminToken>),
    /// The node's token file.
    File {
        /// Where the file is.
        path: PathBuf,
        /// Whether the command works on that data directory, rather than
        /// looking for the node's.
        given: bool,
    },
    /// The node's data directory is not known, and why.
    Unlocated(String),
    /// The URL names an address no node listens on, and [`TOKEN_ENV`] is not
    /// set.
    OtherAddress,
}

impl TokenSource {
    /// Find where the token comes from: [`TOKEN_ENV`]; else the file in
    /// `data_dir`, for a command that already knows the node's data
    /// directory; else the file in the data directory the daemon would use
    /// ([`DATA_DIR_ENV`], then `identity.data_dir` in the config, then
    /// `~/.decdn`).
    pub(crate) fn locate(data_dir: Option<&Path>, config_path: Option<&Path>) -> Self {
        Self::locate_from(
            std::env::var_os(TOKEN_ENV),
            data_dir,
            std::env::var_os(DATA_DIR_ENV),
            config_path,
        )
    }

    /// [`Self::locate`] over the values of the two env vars.
    fn locate_from(
        env_token: Option<OsString>,
        data_dir: Option<&Path>,
        env_data_dir: Option<OsString>,
        config_path: Option<&Path>,
    ) -> Self {
        if let Some(raw) = env_token {
            return Self::Env(raw.to_str().and_then(AdminToken::parse));
        }
        if let Some(dir) = data_dir {
            return Self::File {
                path: AdminToken::path_in(dir),
                given: true,
            };
        }
        let env_data_dir = env_data_dir
            .filter(|dir| !dir.is_empty())
            .map(PathBuf::from);
        let dir = match env_data_dir {
            // The env var wins over the config, so the config is not read.
            Some(dir) => Some(expand_tilde(&dir)),
            None => match chain_ctx::load_data_dir(config_path) {
                Ok(dir) => dir.or_else(cli::common::default_data_dir),
                Err(e) => return Self::Unlocated(one_line(&e)),
            },
        };
        match dir {
            Some(dir) => Self::File {
                path: AdminToken::path_in(&dir),
                given: false,
            },
            None => Self::Unlocated("there is no home directory to look in".to_owned()),
        }
    }

    /// The URL to dial for the node at `url`, and the source of its token. A
    /// node listens on `127.0.0.1` alone, so the token in a file on this host
    /// goes to that address and nowhere else: on another loopback address, the
    /// listener can be another user's. The token of [`TOKEN_ENV`] goes to the
    /// node the operator names.
    fn for_url(self, url: String) -> (String, Self) {
        if matches!(self, Self::Env(_)) {
            return (url, self);
        }
        match node_url(&url) {
            Some(url) => (url, self),
            None => (url, Self::OtherAddress),
        }
    }

    /// Read the token, or say why there is none.
    fn read(&self) -> Result<AdminToken, String> {
        match self {
            Self::Env(Some(token)) => Ok(token.clone()),
            Self::Env(None) => Err(format!(
                "{TOKEN_ENV} does not hold a token (64 hexadecimal characters); set it to what \
                 admin.token in the node's data directory holds"
            )),
            Self::File { path, given } => AdminToken::read_from(path).map_err(|e| match e.kind() {
                io::ErrorKind::NotFound => {
                    let name_the_dir = if *given {
                        "pass the node's data directory with --data-dir".to_owned()
                    } else {
                        format!("set {DATA_DIR_ENV} to the node's data directory")
                    };
                    format!(
                        "there is no token at {}; run this command as the node's user, or \
                         {name_the_dir}, or pass the --config that names it, or set {TOKEN_ENV} \
                         to what the node's admin.token holds",
                        path.display()
                    )
                }
                io::ErrorKind::PermissionDenied => format!(
                    "cannot read the token at {}: permission denied; run this command as root or \
                     as the node's user",
                    path.display()
                ),
                _ => format!("cannot read the token at {}: {e}", path.display()),
            }),
            Self::Unlocated(why) => Err(format!(
                "cannot tell where the node keeps its token: {why}; set {TOKEN_ENV}"
            )),
            Self::OtherAddress => Err(format!(
                "the admin URL does not name 127.0.0.1, the one address a node listens on, so \
                 the CLI does not send it the token of a file; correct the URL, or set \
                 {TOKEN_ENV} to what admin.token in that node's data directory holds"
            )),
        }
    }

    /// Why the node refuses a token this source gave.
    fn refused(&self) -> String {
        match self {
            Self::File { path, .. } => format!(
                "the token at {} is not this node's; the node started again and made a new one, \
                 or the file belongs to another node",
                path.display()
            ),
            Self::Env(_) | Self::Unlocated(_) | Self::OtherAddress => format!(
                "the token in {TOKEN_ENV} is not this node's; the node makes a new one at each \
                 start, so set it again from admin.token in the node's data directory"
            ),
        }
    }
}

/// `url` when it names `127.0.0.1`. `localhost` becomes that address, because
/// the name can also resolve to `::1`, where no node listens. `None` for any
/// other host and for a URL that does not parse.
fn node_url(url: &str) -> Option<String> {
    let mut parsed = url::Url::parse(url).ok()?;
    match parsed.host()? {
        url::Host::Ipv4(ip) if ip == Ipv4Addr::LOCALHOST => Some(url.to_owned()),
        // `Url` keeps the host of an `http` URL in lower case.
        url::Host::Domain("localhost") => {
            parsed.set_ip_host(Ipv4Addr::LOCALHOST.into()).ok()?;
            Some(parsed.into())
        }
        _ => None,
    }
}

/// A client of one node's admin RPC that sends the node's token.
pub(crate) struct AdminConn {
    /// The client the admin methods are called on.
    pub(crate) client: HttpClient,
    url: String,
    timeout: Duration,
    source: TokenSource,
    /// The token `client` sends, or why it sends none.
    token: Result<AdminToken, String>,
}

impl AdminConn {
    /// Check `--timeout-ms`, resolve the URL of the admin listener and the
    /// source of its token, and build the client. `data_dir` is the node's
    /// data directory, when the command knows it (see
    /// [`TokenSource::locate`]).
    pub(crate) fn open(
        admin_url: Option<&str>,
        config_path: Option<&Path>,
        data_dir: Option<&Path>,
        timeout_ms: u64,
    ) -> anyhow::Result<Self> {
        anyhow::ensure!(
            timeout_ms > 0,
            "--timeout-ms must be > 0 (jsonrpsee treats Duration::ZERO as \
             'never' rather than 'sub-millisecond deadline')"
        );
        let url = resolve_admin_url(admin_url, config_path)?;
        Self::dial(
            url,
            Duration::from_millis(timeout_ms),
            TokenSource::locate(data_dir, config_path),
        )
    }

    /// Build the client for the admin listener at `url`, with the token
    /// `source` gives a node there (see [`TokenSource::for_url`]) and `timeout`
    /// as the deadline of each request. Every admin-RPC client the CLI dials
    /// comes from here.
    pub(crate) fn dial(
        url: String,
        timeout: Duration,
        source: TokenSource,
    ) -> anyhow::Result<Self> {
        let (url, source) = source.for_url(url);
        let token = source.read();
        Ok(Self {
            client: client(&url, timeout, token.as_ref().ok())?,
            url,
            timeout,
            source,
            token,
        })
    }

    /// The URL it dials.
    pub(crate) fn url(&self) -> &str {
        &self.url
    }

    /// Read the token again, and send the new one from now on if it changed:
    /// a node that started again has a new token.
    pub(crate) fn refresh(&mut self) -> anyhow::Result<()> {
        let token = self.source.read();
        if token != self.token {
            self.client = client(&self.url, self.timeout, token.as_ref().ok())?;
            self.token = token;
        }
        Ok(())
    }

    /// Word a failed call for the operator:
    ///
    /// - `401` → what is wrong with the token.
    /// - `Transport` with an `ECONNREFUSED` in the source chain → "admin
    ///   isn't there" (check it's running / port).
    /// - `RequestTimeout` → "admin is slow" (stuck lock, overloaded).
    /// - `Call` → the server returned a JSON-RPC application error; surface
    ///   the code and message so the operator can tell a misconfigured
    ///   method name from a real server failure.
    /// - Anything else → passed through with the URL as context.
    pub(crate) fn error(&self, err: JsonRpcClientError) -> anyhow::Error {
        let url = &self.url;
        if is_unauthorized(&err) {
            return anyhow::anyhow!("admin at {url} refused the request: {}", self.refusal());
        }
        match err {
            JsonRpcClientError::RequestTimeout => anyhow::anyhow!(
                "admin at {url} did not respond within {}ms; \
                 the node may be overloaded or blocked on a long lock hold",
                self.timeout.as_millis()
            ),
            JsonRpcClientError::Transport(inner) => {
                if is_connection_refused(inner.as_ref()) {
                    anyhow::anyhow!(
                        "admin at {url} refused the connection ({inner}); is the node \
                         running, and is admin_port configured correctly?",
                    )
                } else {
                    anyhow::anyhow!("admin request to {url} failed: {inner}")
                }
            }
            JsonRpcClientError::Call(obj) => anyhow::anyhow!(
                "admin at {url} returned JSON-RPC error {code}: {msg}",
                code = obj.code(),
                msg = obj.message(),
            ),
            other => anyhow::Error::new(other).context(format!("admin request to {url} failed")),
        }
    }

    /// What to tell the operator about a `401`: why no token was sent, or why
    /// the one that was sent is the wrong one.
    pub(crate) fn refusal(&self) -> String {
        match &self.token {
            Ok(_) => self.source.refused(),
            Err(why) => why.clone(),
        }
    }
}

/// Whether the admin server answered `401`: it is up, and the request did not
/// carry its token.
pub(crate) fn is_unauthorized(err: &JsonRpcClientError) -> bool {
    let JsonRpcClientError::Transport(inner) = err else {
        return false;
    };
    matches!(
        inner.downcast_ref::<TransportError>(),
        Some(TransportError::Rejected { status_code: 401 })
    )
}

/// The JSON-RPC client for `url` that sends `token`.
fn client(url: &str, timeout: Duration, token: Option<&AdminToken>) -> anyhow::Result<HttpClient> {
    let mut headers = HeaderMap::new();
    if let Some(token) = token {
        let mut value = HeaderValue::from_str(token.expose())
            .map_err(|_| anyhow::anyhow!("the admin token is not a header value"))?;
        // Keeps the token out of the client's `Debug` output.
        value.set_sensitive(true);
        headers.insert(TOKEN_HEADER, value);
    }
    HttpClientBuilder::default()
        .request_timeout(timeout)
        .set_headers(headers)
        .build(url)
        .with_context(|| format!("failed to build admin JSON-RPC client for {url}"))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::panic)]
mod tests;
