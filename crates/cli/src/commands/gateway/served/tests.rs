use std::sync::Mutex;

use alloy::primitives::Address;
use http_body_util::StreamBody;

use super::*;

/// What one logged response reported: its outcome, the bytes it delivered
/// and what answered it.
type Seen = Arc<Mutex<Vec<(Outcome, u64, Option<Answered>)>>>;

/// A response tagged as [`Gateway::paid`](super::super::Gateway::paid) and a
/// pull tag it, whose body yields `frames`, and what its line reports.
fn tagged(
    status: StatusCode,
    frames: Vec<Result<&'static str, &'static str>>,
) -> (Response<Body>, Seen) {
    let frames = frames.into_iter().map(|frame| {
        frame
            .map(|data| Frame::data(Bytes::from_static(data.as_bytes())))
            .map_err(std::io::Error::other)
    });
    let body = StreamBody::new(futures_util::stream::iter(frames)).boxed();
    let mut response = Response::builder().status(status).body(body).unwrap();
    response.extensions_mut().insert(Asked {
        uri: "decdn:00".to_owned(),
        payer: Some(PayerLabel {
            signer: Address::repeat_byte(1),
            pool: alloy::primitives::B256::repeat_byte(2),
        }),
    });
    response
        .extensions_mut()
        .insert(Answered::Pull { span: Some(5) });
    let seen = Seen::default();
    let into = Arc::clone(&seen);
    let report: Report = Arc::new(move |line: &Line| {
        into.lock()
            .unwrap()
            .push((line.outcome(), line.delivered, line.answered));
    });
    (reported(response, "decdn.test", report), seen)
}

#[tokio::test]
async fn a_whole_body_reports_complete_with_its_bytes() {
    let (response, seen) = tagged(StatusCode::OK, vec![Ok("ab"), Ok("cde")]);
    let body = response.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(body.as_ref(), b"abcde");
    assert_eq!(
        *seen.lock().unwrap(),
        [(Outcome::Complete, 5, Some(Answered::Pull { span: Some(5) }))]
    );
}

#[tokio::test]
async fn a_body_the_client_drops_reports_it() {
    let (response, seen) = tagged(StatusCode::OK, vec![Ok("ab"), Ok("cde")]);
    let mut body = response.into_body();
    body.frame().await.unwrap().unwrap();
    assert!(
        seen.lock().unwrap().is_empty(),
        "nothing until the body ends"
    );
    drop(body);
    assert_eq!(
        seen.lock().unwrap()[..],
        [(
            Outcome::EndedByClient,
            2,
            Some(Answered::Pull { span: Some(5) })
        )]
    );
}

#[tokio::test]
async fn a_body_that_fails_reports_its_error() {
    let (response, seen) = tagged(StatusCode::OK, vec![Ok("ab"), Err("gave up")]);
    assert!(response.into_body().collect().await.is_err());
    assert_eq!(
        seen.lock().unwrap()[..],
        [(
            Outcome::Failed("gave up".to_owned()),
            2,
            Some(Answered::Pull { span: Some(5) })
        )]
    );
}

#[tokio::test]
async fn an_error_status_reports_a_refusal() {
    let (response, seen) = tagged(StatusCode::NOT_FOUND, vec![Ok("no node holds this blob\n")]);
    response.into_body().collect().await.unwrap();
    assert_eq!(
        seen.lock().unwrap().first().unwrap().0,
        Outcome::Refused(StatusCode::NOT_FOUND)
    );
}

/// The logged body keeps the inner body's size, so a fixed-length answer
/// keeps its `Content-Length`, and an empty body the server never polls
/// still reports complete.
#[tokio::test]
async fn a_logged_body_keeps_its_size() {
    let seen = Seen::default();
    let into = Arc::clone(&seen);
    let report: Report = Arc::new(move |line: &Line| {
        into.lock()
            .unwrap()
            .push((line.outcome(), line.delivered, line.answered));
    });
    let mut response = Response::new(super::super::super::local_http::full("abc".to_owned()));
    response.extensions_mut().insert(Asked {
        uri: "decdn:00".to_owned(),
        payer: None,
    });
    let response = reported(response, "decdn.test", Arc::clone(&report));
    assert_eq!(response.body().size_hint().exact(), Some(3));
    drop(response);
    let mut empty = Response::new(super::super::super::local_http::full(String::new()));
    empty.extensions_mut().insert(Asked {
        uri: "decdn:00".to_owned(),
        payer: None,
    });
    let empty = reported(empty, "decdn.test", report);
    assert!(empty.body().is_end_stream());
    drop(empty);
    assert_eq!(
        *seen.lock().unwrap(),
        [
            (Outcome::EndedByClient, 0, None),
            (Outcome::Complete, 0, None)
        ]
    );
}

#[tokio::test]
async fn an_untagged_response_is_not_logged() {
    let seen = Seen::default();
    let into = Arc::clone(&seen);
    let report: Report = Arc::new(move |line: &Line| {
        into.lock()
            .unwrap()
            .push((line.outcome(), line.delivered, line.answered));
    });
    let response = Response::new(super::super::super::local_http::full("ok".to_owned()));
    let response = reported(response, "decdn.test", report);
    response.into_body().collect().await.unwrap();
    assert!(seen.lock().unwrap().is_empty());
}
