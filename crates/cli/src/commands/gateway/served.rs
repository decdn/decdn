//! One log line per request that a capability could pay for: the
//! `decdn:` URI, the host it arrived on, whether the cache or a pull
//! answered it, what the response delivered, the capability that paid, and
//! the outcome as the client saw it.
//!
//! The handlers tag the response: [`Gateway::paid`](super::Gateway::paid)
//! with [`Asked`], and the cache or the pull that streams the body with
//! [`Answered`]. [`logged`] then wraps the body, and the line goes out when
//! the body ends or the client drops it. The client address stays in the
//! proxy's log, which joins this one on time and path.

use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll, ready};

use bytes::Bytes;
use http_body_util::BodyExt as _;
use hyper::body::{Body as HttpBody, Frame, SizeHint};
use hyper::{Response, StatusCode};

use super::super::local_http::Body;
use super::PayerLabel;

/// The paid request a response answers, as [`Gateway::paid`] saw it.
///
/// [`Gateway::paid`]: super::Gateway::paid
#[derive(Debug, Clone)]
pub(super) struct Asked {
    /// The request's `decdn:` URI.
    pub(super) uri: String,
    /// The capability that paid, or `None` when nothing the gateway holds
    /// could pay and the cache answered alone.
    pub(super) payer: Option<PayerLabel>,
}

/// What streamed the response body.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Answered {
    /// The cache held every byte: no pull, no capability spent.
    Cache,
    /// A pull, which paid for at most `span` bytes: the blob or the window
    /// it was asked for, `None` when its size was unknown.
    Pull {
        /// The bytes the pull was asked for.
        span: Option<u64>,
    },
}

/// How a logged response ended, as its client saw it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) enum Outcome {
    /// The body went out whole.
    Complete,
    /// The client dropped the body before its end.
    EndedByClient,
    /// The body ended with an error: the pull gave up or failed after its
    /// first byte.
    Failed(String),
    /// The gateway answered with an error status and no content.
    Refused(StatusCode),
}

impl Outcome {
    const fn label(&self) -> &'static str {
        match self {
            Self::Complete => "complete",
            Self::EndedByClient => "ended by client",
            Self::Failed(_) => "failed",
            Self::Refused(_) => "refused",
        }
    }
}

/// `response` with its body logged once it ends, when [`Gateway::paid`]
/// tagged it ([`Asked`]); any other response as it is.
///
/// [`Gateway::paid`]: super::Gateway::paid
pub(super) fn logged(response: Response<Body>, host: &str) -> Response<Body> {
    reported(response, host, Arc::new(Line::emit))
}

/// [`logged`], with `report` called once on the line the body ends with.
fn reported(response: Response<Body>, host: &str, report: Report) -> Response<Body> {
    let Some(asked) = response.extensions().get::<Asked>().cloned() else {
        return response;
    };
    let answered = response.extensions().get::<Answered>().copied();
    let status = response.status();
    let (parts, body) = response.into_parts();
    let body = BodyLog {
        body,
        line: Line {
            asked,
            answered,
            host: host.to_owned(),
            status,
            delivered: 0,
            outcome: None,
        },
        report,
    };
    Response::from_parts(parts, body.boxed())
}

/// What the log line says, filled in as the body goes out.
#[derive(Debug)]
pub(super) struct Line {
    asked: Asked,
    answered: Option<Answered>,
    host: String,
    status: StatusCode,
    /// Body bytes handed to the client so far.
    delivered: u64,
    /// Set once the body ends; `None` when the client dropped it first.
    outcome: Option<Outcome>,
}

impl Line {
    /// How the response ended: an error status is a refusal whatever its
    /// body did.
    pub(super) fn outcome(&self) -> Outcome {
        if !self.status.is_success() {
            return Outcome::Refused(self.status);
        }
        self.outcome.clone().unwrap_or(Outcome::EndedByClient)
    }

    fn emit(&self) {
        let outcome = self.outcome();
        let (answered, span) = match self.answered {
            Some(Answered::Cache) => ("cache", None),
            Some(Answered::Pull { span }) => ("pull", span),
            None => ("none", None),
        };
        let error = match &outcome {
            Outcome::Failed(error) => Some(error.as_str()),
            _ => None,
        };
        tracing::info!(
            uri = %self.asked.uri,
            host = %self.host,
            answered,
            status = self.status.as_u16(),
            delivered_bytes = self.delivered,
            pull_span_bytes = span,
            signer = self.asked.payer.map(|p| p.signer.to_string()),
            pool = self.asked.payer.map(|p| p.pool.to_string()),
            outcome = outcome.label(),
            error,
            "gateway request served"
        );
    }
}

/// What a logged body calls with its line when it ends.
type Report = Arc<dyn Fn(&Line) + Send + Sync>;

/// A logged body: the inner body, which it passes through with its size
/// hint, and the line it reports when it drops, at its end or when the
/// client drops it.
struct BodyLog {
    body: Body,
    line: Line,
    report: Report,
}

impl Drop for BodyLog {
    fn drop(&mut self) {
        // A body the server never had to poll (an empty one) is whole.
        if self.line.outcome.is_none() && self.body.is_end_stream() {
            self.line.outcome = Some(Outcome::Complete);
        }
        (self.report)(&self.line);
    }
}

impl HttpBody for BodyLog {
    type Data = Bytes;
    type Error = std::io::Error;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, std::io::Error>>> {
        let this = &mut *self;
        if this.line.outcome.is_some() {
            return Poll::Ready(None);
        }
        let polled = ready!(Pin::new(&mut this.body).poll_frame(cx));
        match &polled {
            Some(Ok(frame)) => {
                if let Some(data) = frame.data_ref() {
                    let n = u64::try_from(data.len()).unwrap_or(u64::MAX);
                    this.line.delivered = this.line.delivered.saturating_add(n);
                }
            }
            Some(Err(e)) => this.line.outcome = Some(Outcome::Failed(e.to_string())),
            None => this.line.outcome = Some(Outcome::Complete),
        }
        Poll::Ready(polled)
    }

    fn is_end_stream(&self) -> bool {
        self.line.outcome.is_some() || self.body.is_end_stream()
    }

    fn size_hint(&self) -> SizeHint {
        self.body.size_hint()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests;
