//! HTTP JSON-RPC stubs: [`RpcStub`], which answers as its test says, and
//! [`GasStub`], which answers a gas estimate and records the gas limit and
//! chain id of every transaction sent to it.
//!
//! The provider builders take a URL, not a transport, so a test that checks
//! what a builder puts on the wire needs a real HTTP endpoint. [`GasStub`]
//! answers `eth_estimateGas` with a fixed estimate and accepts
//! `eth_sendRawTransaction`, decoding the gas limit out of the signed
//! envelope. A request that leaves the nonce, chain id and fee fields unset
//! also gets answers for those reads.

use std::sync::{Arc, Mutex, PoisonError};

use alloy::consensus::{Transaction, TxEnvelope};
use alloy::eips::eip2718::Decodable2718;
use alloy::primitives::hex;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};

use super::SCRIPTED_TX;

/// What an [`RpcStub`] answers one call with: its result, or the code and
/// message of a JSON-RPC error.
pub type RpcAnswer = Result<Value, (i64, &'static str)>;

/// The answer to a method a stub does not know.
pub const METHOD_NOT_FOUND: RpcAnswer = Err((-32601, "method not found"));

type Answer = dyn Fn(&str, &Value) -> RpcAnswer + Send + Sync;

/// A local HTTP JSON-RPC endpoint. It stops when the stub drops.
#[derive(Debug)]
pub struct RpcStub {
    url: String,
    server: tokio::task::JoinHandle<()>,
}

impl RpcStub {
    /// Bind a loopback port and serve on it, answering each call with what
    /// `answer` gives for its method and params.
    ///
    /// # Errors
    ///
    /// Fails if no loopback port can be bound.
    pub async fn spawn(
        answer: impl Fn(&str, &Value) -> RpcAnswer + Send + Sync + 'static,
    ) -> std::io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let url = format!("http://{}", listener.local_addr()?);
        let server = tokio::spawn(accept(listener, Arc::new(answer)));
        Ok(Self { url, server })
    }

    /// The endpoint's URL.
    #[must_use]
    pub fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for RpcStub {
    fn drop(&mut self) {
        self.server.abort();
    }
}

/// An [`RpcStub`] that answers `eth_estimateGas` with the
/// estimate it was spawned with, `eth_chainId` with 1,
/// `eth_getTransactionCount` with 0, and the fee reads with 1 wei. It answers
/// `eth_sendRawTransaction` with [`SCRIPTED_TX`] and records the transaction's
/// gas limit and chain id. Every other method gets [`METHOD_NOT_FOUND`].
#[derive(Debug)]
pub struct GasStub {
    rpc: RpcStub,
    sent: Arc<Mutex<Vec<TxEnvelope>>>,
}

impl GasStub {
    /// Bind a loopback port and serve on it, answering every gas estimate
    /// with `estimate`.
    ///
    /// # Errors
    ///
    /// Fails if no loopback port can be bound.
    pub async fn spawn(estimate: u64) -> std::io::Result<Self> {
        let sent = Arc::new(Mutex::new(Vec::new()));
        let record = Arc::clone(&sent);
        let rpc =
            RpcStub::spawn(move |method, params| gas_answer(method, params, estimate, &record))
                .await?;
        Ok(Self { rpc, sent })
    }

    /// The endpoint's URL.
    #[must_use]
    pub fn url(&self) -> &str {
        self.rpc.url()
    }

    /// The gas limit of each transaction sent so far, in arrival order.
    #[must_use]
    pub fn sent_gas_limits(&self) -> Vec<u64> {
        self.sent().iter().map(Transaction::gas_limit).collect()
    }

    /// The chain id each transaction sent so far was signed for, in arrival
    /// order.
    #[must_use]
    pub fn sent_chain_ids(&self) -> Vec<Option<u64>> {
        self.sent().iter().map(Transaction::chain_id).collect()
    }

    fn sent(&self) -> Vec<TxEnvelope> {
        self.sent
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }
}

async fn accept(listener: TcpListener, answer: Arc<Answer>) {
    while let Ok((stream, _)) = listener.accept().await {
        tokio::spawn(serve(stream, Arc::clone(&answer)));
    }
}

/// Serve HTTP/1.1 requests on one keep-alive connection until it closes.
async fn serve(stream: TcpStream, answer: Arc<Answer>) {
    let mut reader = BufReader::new(stream);
    loop {
        let mut content_length = 0;
        loop {
            let mut line = String::new();
            match reader.read_line(&mut line).await {
                Ok(0) | Err(_) => return,
                Ok(_) => {}
            }
            let line = line.trim_end();
            if line.is_empty() {
                break;
            }
            if let Some((name, value)) = line.split_once(':')
                && name.eq_ignore_ascii_case("content-length")
            {
                content_length = value.trim().parse().unwrap_or(0);
            }
        }
        let mut body = vec![0; content_length];
        if reader.read_exact(&mut body).await.is_err() {
            return;
        }
        let reply = match serde_json::from_slice::<Value>(&body) {
            Ok(Value::Array(calls)) => {
                Value::Array(calls.iter().map(|call| reply(call, &*answer)).collect())
            }
            Ok(call) => reply(&call, &*answer),
            Err(_) => json!({
                "jsonrpc": "2.0",
                "id": null,
                "error": { "code": -32700, "message": "parse error" },
            }),
        };
        let reply = reply.to_string();
        let head = format!(
            "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n",
            reply.len()
        );
        let stream = reader.get_mut();
        if stream.write_all(head.as_bytes()).await.is_err()
            || stream.write_all(reply.as_bytes()).await.is_err()
        {
            return;
        }
    }
}

fn reply(call: &Value, answer: &Answer) -> Value {
    let id = call.get("id").cloned().unwrap_or(Value::Null);
    let method = call.get("method").and_then(Value::as_str).unwrap_or("");
    match answer(method, call.get("params").unwrap_or(&Value::Null)) {
        Ok(result) => json!({ "jsonrpc": "2.0", "id": id, "result": result }),
        Err((code, message)) => json!({
            "jsonrpc": "2.0",
            "id": id,
            "error": { "code": code, "message": message },
        }),
    }
}

fn gas_answer(
    method: &str,
    params: &Value,
    estimate: u64,
    sent: &Mutex<Vec<TxEnvelope>>,
) -> RpcAnswer {
    match method {
        "eth_estimateGas" => Ok(json!(format!("{estimate:#x}"))),
        "eth_chainId" | "eth_gasPrice" | "eth_maxPriorityFeePerGas" => Ok(json!("0x1")),
        "eth_getTransactionCount" => Ok(json!("0x0")),
        "eth_sendRawTransaction" => {
            let tx = params
                .get(0)
                .and_then(Value::as_str)
                .and_then(|raw| hex::decode(raw).ok())
                .and_then(|bytes| TxEnvelope::decode_2718(&mut bytes.as_slice()).ok())
                .ok_or((-32602, "undecodable transaction"))?;
            sent.lock().unwrap_or_else(PoisonError::into_inner).push(tx);
            Ok(json!(SCRIPTED_TX))
        }
        _ => METHOD_NOT_FOUND,
    }
}
