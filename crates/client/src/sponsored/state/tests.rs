use std::cell::RefCell;
use std::time::Duration;

use super::*;
use crate::uri::{DecdnUri, UriTarget};

fn job(name: &str, closing: &CancellationToken) -> (Job, Arc<PullState>) {
    let state = PullState::new(closing.child_token());
    let request = PullRequest::new(DecdnUri::new([0; 32], UriTarget::Blob, None), name);
    let job = Job {
        request,
        state: Arc::clone(&state),
    };
    (job, state)
}

/// A state whose pull has started.
fn started() -> Arc<PullState> {
    let state = PullState::new(CancellationToken::new());
    assert!(state.begin());
    state
}

fn paths(paths: &[&str]) -> Vec<String> {
    paths.iter().map(|&path| path.to_owned()).collect()
}

/// What `fut` gives now, with no time to wait for another task.
async fn at_once<T>(fut: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(5), fut)
        .await
        .expect("it resolves at once")
}

/// Two pulls on one key would race its voucher totals.
#[tokio::test(start_paused = true)]
async fn pulls_run_one_at_a_time_in_the_order_they_were_started() {
    let closing = CancellationToken::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let log = RefCell::new(Vec::new());
    let mut states = Vec::new();
    for name in ["a", "b", "c"] {
        let (job, state) = job(name, &closing);
        assert!(tx.send(job).is_ok());
        states.push(state);
    }
    drop(tx);
    serve(&mut rx, &closing, async |job: &Job| {
        let name = job.request.out_dir.display().to_string();
        log.borrow_mut().push(format!("{name} starts"));
        tokio::time::sleep(Duration::from_secs(1)).await;
        log.borrow_mut().push(format!("{name} ends"));
        Ok(Summary::default())
    })
    .await;
    assert_eq!(
        log.into_inner(),
        [
            "a starts", "a ends", "b starts", "b ends", "c starts", "c ends"
        ]
    );
    for state in states {
        assert_eq!(at_once(state.ended()).await, Ok(Summary::default()));
        assert_eq!(state.progress().phase, Phase::Done);
    }
}

/// A queued pull's cancel does not wait for the pull ahead of it.
#[tokio::test(start_paused = true)]
async fn a_cancelled_queued_pull_ends_at_once_and_never_runs() {
    let closing = CancellationToken::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (job, state) = job("a", &closing);
    assert!(tx.send(job).is_ok());
    drop(tx);
    state.cancel();
    assert_eq!(at_once(state.ended()).await, Err(SponsoredError::Cancelled));
    serve(&mut rx, &closing, async |_: &Job| panic!("it must not run")).await;
    assert_eq!(at_once(state.ended()).await, Err(SponsoredError::Cancelled));
}

/// A running pull ends only once it has stopped, so a pull started after its
/// end finds nothing of it still at work.
#[tokio::test(start_paused = true)]
async fn a_cancelled_running_pull_ends_when_it_stops() {
    let state = started();
    state.cancel();
    assert!(state.cancel.is_cancelled());
    let waited = tokio::time::timeout(Duration::from_secs(5), state.ended()).await;
    assert!(waited.is_err(), "it has not stopped yet");
    state.end(Err(SponsoredError::Cancelled));
    assert_eq!(at_once(state.ended()).await, Err(SponsoredError::Cancelled));
}

/// A close cancels the running pull and every queued one.
#[tokio::test(start_paused = true)]
async fn closing_ends_the_running_pull_and_every_queued_one() {
    let closing = CancellationToken::new();
    let (tx, mut rx) = mpsc::unbounded_channel();
    let (running, first) = job("a", &closing);
    let (queued, second) = job("b", &closing);
    assert!(tx.send(running).is_ok() && tx.send(queued).is_ok());
    {
        let mut ran = 0;
        let served = serve(&mut rx, &closing, async |job: &Job| {
            ran += 1;
            assert_eq!(ran, 1, "the queued pull must not run");
            job.state.cancel.cancelled().await;
            Err(SponsoredError::Cancelled)
        });
        let close = async {
            tokio::time::sleep(Duration::from_secs(1)).await;
            closing.cancel();
        };
        at_once(async { tokio::join!(served, close) }).await;
    }
    // The client's thread drops the queue as it ends.
    drop(rx);
    for state in [first, second] {
        assert_eq!(at_once(state.ended()).await, Err(SponsoredError::Cancelled));
    }
}

/// A client whose thread died leaves no handle waiting.
#[tokio::test(start_paused = true)]
async fn a_dropped_job_ends_its_pull() {
    let (job, state) = job("a", &CancellationToken::new());
    drop(job);
    let result = at_once(state.ended()).await;
    assert!(
        matches!(result, Err(SponsoredError::Other(_))),
        "{result:?}"
    );
}

#[test]
fn the_first_result_stands() {
    let state = started();
    state.end(Ok(Summary::default()));
    state.end(Err(SponsoredError::Cancelled));
    assert_eq!(state.now.borrow().result, Some(Ok(Summary::default())));
}

#[test]
fn a_pull_goes_from_queued_through_its_phases_to_done() {
    let state = PullState::new(CancellationToken::new());
    assert_eq!(state.progress().phase, Phase::Queued);
    assert!(state.begin());
    assert_eq!(state.progress().phase, Phase::Finding);
    state.set_phase(Phase::AwaitingToken);
    assert_eq!(state.progress().phase, Phase::AwaitingToken);
    state.set_phase(Phase::Finding);
    let observer = Observer(Arc::clone(&state));
    observer.run_started(None);
    let file = observer.file_started(&paths(&["a"]), 0);
    // Finding the nodes is all a pull does when none has its content.
    assert_eq!(state.progress().phase, Phase::Finding);
    file.delivered(5, 20);
    assert_eq!(state.progress().phase, Phase::Downloading);
    state.end(Err(SponsoredError::Cancelled));
    assert_eq!(state.progress().phase, Phase::Done);
    file.delivered(6, 20);
    assert_eq!(state.progress().phase, Phase::Done);
}

/// An application that divides by a total must see that there is none yet.
#[test]
fn the_number_of_files_is_unknown_until_the_plan() {
    let state = started();
    assert_eq!(state.progress().files_total, None);
    state.plan(3);
    assert_eq!(state.progress().files_total, Some(3));
}

#[test]
fn progress_sums_the_files() {
    let state = started();
    state.plan(3);
    let observer = Observer(Arc::clone(&state));
    observer.run_started(Some(30));
    let a = observer.file_started(&paths(&["a", "copy-of-a"]), 10);
    let b = observer.file_started(&paths(&["b"]), 20);
    a.delivered(10, 10);
    a.finished();
    b.delivered(5, 20);
    assert_eq!(
        state.progress(),
        Progress {
            phase: Phase::Downloading,
            received: 15,
            total: Some(30),
            files_done: 2,
            files_total: Some(3),
        }
    );
}

/// A lone blob declares no size until a node proves one.
#[test]
fn a_blob_with_no_declared_size_takes_its_total_from_the_fetch() {
    let state = started();
    state.plan(1);
    let observer = Observer(Arc::clone(&state));
    observer.run_started(None);
    let file = observer.file_started(&paths(&["a"]), 0);
    assert_eq!(state.progress().total, None);
    file.delivered(5, 20);
    assert_eq!(state.progress().total, Some(20));
}

/// The next attempt skips the files already on disk and reports nothing for
/// them, so they keep what the last one reported.
#[test]
fn progress_never_falls_back_when_an_attempt_follows_another() {
    let state = started();
    state.plan(2);
    let observer = Observer(Arc::clone(&state));
    observer.run_started(Some(30));
    let a = observer.file_started(&paths(&["a"]), 10);
    a.delivered(10, 10);
    a.finished();
    let b = observer.file_started(&paths(&["b"]), 20);
    b.delivered(8, 20);
    b.finished();
    assert_eq!(
        (state.progress().received, state.progress().files_done),
        (18, 1)
    );

    let observer = Observer(Arc::clone(&state));
    observer.run_started(Some(30));
    assert_eq!(
        (state.progress().received, state.progress().files_done),
        (18, 1)
    );
    let b = observer.file_started(&paths(&["b"]), 20);
    assert_eq!(state.progress().received, 18);
    b.delivered(20, 20);
    b.finished();
    assert_eq!(
        (state.progress().received, state.progress().files_done),
        (30, 2)
    );
}

/// Files already on disk report no progress, and the pull that skipped them
/// still ends at its total.
#[test]
fn a_pull_that_succeeds_ends_at_its_total() {
    let state = started();
    state.plan(2);
    Observer(Arc::clone(&state)).run_started(Some(30));
    state.end(Ok(Summary::default()));
    assert_eq!(
        state.progress(),
        Progress {
            phase: Phase::Done,
            received: 30,
            total: Some(30),
            files_done: 2,
            files_total: Some(2),
        }
    );
}

/// An application divides by the total it is given.
#[test]
fn an_empty_bundle_has_no_total_to_divide_by() {
    let state = started();
    state.plan(0);
    assert_eq!(state.progress().total, None);
}
