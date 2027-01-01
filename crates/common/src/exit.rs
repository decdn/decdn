//! The end of the process: how long it waits for blocking calls.

use std::future::Future;
use std::time::Duration;

/// How long the process waits, after its work ended, for blocking calls that
/// still run. The node and the gateway flush their stores before they stop, so
/// what is left is a call that hangs, such as a write to a disk that does not
/// answer.
pub const BLOCKING_GRACE: Duration = Duration::from_secs(15);

/// Run `main` on a new multi-thread runtime, and return its output once the
/// runtime is gone. A blocking call that still runs `grace` after `main` ended is
/// left behind, so it cannot keep the process from its exit.
///
/// # Errors
///
/// The runtime does not start.
pub fn run<T>(grace: Duration, main: impl Future<Output = T>) -> std::io::Result<T> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    let output = runtime.block_on(main);
    runtime.shutdown_timeout(grace);
    Ok(output)
}

#[cfg(test)]
mod tests;
