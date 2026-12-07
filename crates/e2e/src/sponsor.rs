//! A running `decdn sponsor`, the capability signer a publisher's backend
//! calls.

use std::path::Path;
use std::process::{Child, ExitStatus, Stdio};
use std::time::Duration;

use anyhow::Context;

use crate::cli::decdn_command;
use crate::ports::PortReservation;

/// The bearer token every [`Sponsor`] takes.
pub const TOKEN: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

/// A `decdn sponsor` process, killed and reaped if the test ends before it
/// exits on its own, so a failed assertion never leaves it running.
#[derive(Debug)]
pub struct Sponsor {
    child: Option<Child>,
    base: String,
    /// Held until the test ends, so no other process takes the port first.
    _port: PortReservation,
}

impl Sponsor {
    /// Start `decdn sponsor` from `home`, with `args` beside its address and
    /// [`TOKEN`]. It answers some time after this returns.
    ///
    /// # Errors
    ///
    /// The token file cannot be written, or the process cannot start.
    pub fn start(home: &Path, keystore_password: &str, args: &[String]) -> anyhow::Result<Self> {
        let token_file = home.join("token");
        std::fs::write(&token_file, TOKEN).context("write the sponsor's token file")?;
        let port = PortReservation::tcp()?;
        let child = decdn_command(home, keystore_password)?
            .arg("sponsor")
            .args(["--listen", &port.addr().to_string()])
            .arg("--token-file")
            .arg(&token_file)
            .args(args)
            .stdout(Stdio::null())
            .spawn()
            .context("spawn decdn sponsor")?;
        Ok(Self {
            child: Some(child),
            base: format!("http://{}", port.addr()),
            _port: port,
        })
    }

    /// The base URL of its API.
    #[must_use]
    pub fn base(&self) -> &str {
        &self.base
    }

    /// Wait until it answers.
    ///
    /// # Errors
    ///
    /// It does not within a minute.
    pub async fn ready(&self) -> anyhow::Result<()> {
        let metrics = format!("{}/metrics", self.base);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
        loop {
            let Err(e) = reqwest::get(&metrics).await else {
                return Ok(());
            };
            anyhow::ensure!(
                tokio::time::Instant::now() < deadline,
                "decdn sponsor never answered: {e}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Ask it to stop (SIGTERM), and wait until it has.
    ///
    /// # Errors
    ///
    /// The signal cannot be sent, or the wait fails.
    pub async fn terminate(mut self) -> anyhow::Result<ExitStatus> {
        let mut child = self.child.take().context("the sponsor already exited")?;
        let pid = nix::unistd::Pid::from_raw(i32::try_from(child.id())?);
        nix::sys::signal::kill(pid, nix::sys::signal::Signal::SIGTERM)?;
        Ok(tokio::task::spawn_blocking(move || child.wait()).await??)
    }
}

impl Drop for Sponsor {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}
