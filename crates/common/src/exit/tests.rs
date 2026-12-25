use super::*;
use std::sync::mpsc;

/// A blocking call that never returns, as a write to a dead disk, does not hold
/// the process.
#[test]
fn a_blocking_call_that_hangs_does_not_hold_the_exit() -> anyhow::Result<()> {
    let (ended_tx, ended_rx) = mpsc::channel();
    // Held to the end of the test, so the blocking call below cannot return.
    let (_hold, hung) = mpsc::channel::<()>();
    std::thread::spawn(move || {
        let output = run(Duration::from_millis(50), async move {
            let (started_tx, started) = tokio::sync::oneshot::channel();
            tokio::task::spawn_blocking(move || {
                let _ = started_tx.send(());
                let _ = hung.recv();
            });
            let _ = started.await;
            7
        });
        let _ = ended_tx.send(output);
    });
    let output = ended_rx.recv_timeout(Duration::from_secs(20))??;
    anyhow::ensure!(output == 7);
    Ok(())
}
