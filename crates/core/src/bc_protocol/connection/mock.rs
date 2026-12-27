//! Scripted request and reply harness that drives `BcCamera` methods without a socket.
//! Not for long-running subscriptions with pushes or for socket failures.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Duration;

use futures::sink::Sink;
use futures::stream::Stream;
use tokio::sync::{
	mpsc::{Sender, channel},
	oneshot,
};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::{BcConnSink, BcConnSource, BcConnection};
use crate::Error;
use crate::Result;
use crate::bc::model::*;
use crate::bc_protocol::BcCamera;

/// Builds the replies to a request; an empty `Vec` is a camera that does not answer.
pub type ReplyFn = Box<dyn FnOnce(&Bc) -> Vec<Bc> + Send + Sync>;

struct Expectation {
	msg_id: u32,
	reply: ReplyFn,
}

/// Collects the scripted exchanges of a [`MockConnection`].
pub struct MockConnectionBuilder {
	expectations: VecDeque<Expectation>,
}

impl Default for MockConnectionBuilder {
	fn default() -> Self {
		Self::new()
	}
}

impl MockConnectionBuilder {
	/// A mock without exchanges.
	pub fn new() -> Self {
		Self {
			expectations: VecDeque::new(),
		}
	}

	/// The next request must carry `msg_id`; the returned value takes the reply.
	pub fn expect_msg(self, msg_id: u32) -> PendingReply {
		PendingReply {
			builder: self,
			msg_id,
		}
	}

	/// Start the mock on the current tokio runtime.
	pub async fn build(self) -> MockConnection {
		MockConnection::start(self.expectations).await
	}

	/// A camera on this mock that may read and write `abilities`. With `&[]` it has reported none, so
	/// every ability check passes.
	pub async fn camera(self, abilities: &[&str]) -> BcCamera {
		let cam = BcCamera::from_mock_connection(self.build().await).await;
		for ability in abilities {
			cam.test_set_ability(*ability, true).await;
		}
		cam
	}
}

/// An expected request that still needs its reply.
pub struct PendingReply {
	builder: MockConnectionBuilder,
	msg_id: u32,
}

impl PendingReply {
	/// Reply with what `f` builds from the request.
	pub fn reply_with<F>(self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc) -> Bc + Send + Sync + 'static,
	{
		self.reply_with_many(move |bc| vec![f(bc)])
	}

	/// Reply 200 with `xml`.
	pub fn reply_xml(self, xml: BcXml) -> MockConnectionBuilder {
		self.reply_with(|req| reply_200_xml(req, xml))
	}

	/// Reply 200 without a payload.
	pub fn reply_ok(self) -> MockConnectionBuilder {
		self.reply_with(reply_200_empty)
	}

	/// Reply with the response code `code` and no payload.
	pub fn reply_err(self, code: u16) -> MockConnectionBuilder {
		self.reply_with(move |req| reply_err_code(req, code))
	}

	/// The camera takes the request and never answers.
	pub fn reply_none(self) -> MockConnectionBuilder {
		self.reply_with_many(|_| vec![])
	}

	/// Several replies in order, as for `get_snapshot`: the XML, then binary chunks with other
	/// `msg_num`s on the same `msg_id`.
	pub fn reply_with_many<F>(mut self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc) -> Vec<Bc> + Send + Sync + 'static,
	{
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply: Box::new(f),
		});
		self.builder
	}

	/// Like [`reply_with`](Self::reply_with), with the request's `BcXml` for `f` to check.
	/// Panics if the request carries no `BcXml`.
	pub fn reply_with_xml<F>(self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc, &crate::bc::xml::BcXml) -> Bc + Send + Sync + 'static,
	{
		self.reply_with(move |bc| f(bc, inspect_xml(bc)))
	}
}

/// The `BcXml` of a request; panics if it carries none.
pub fn inspect_xml(bc: &Bc) -> &crate::bc::xml::BcXml {
	match &bc.body {
		BcBody::ModernMsg(ModernMsg {
			payload: Some(BcPayloads::BcXml(xml)),
			..
		}) => xml,
		_ => panic!(
			"inspect_xml: request msg_id={} has no BcXml payload",
			bc.meta.msg_id
		),
	}
}

/// A running mock connection for `BcCamera::from_mock_connection`.
pub struct MockConnection {
	pub(crate) inner: Arc<BcConnection>,
	injector: MockInjector,
	script: Option<MockScript>,
}

/// Shows whether every expected request came. A command that waits for no reply needs it: a check
/// that fails in the mock's own task fails no test.
pub struct MockScript {
	task: JoinHandle<()>,
	received: oneshot::Receiver<Vec<Bc>>,
}

impl MockScript {
	/// The requests, once the last expected one has come. Panics when one does not come within a
	/// second, and with the panic of a failed check.
	pub async fn finished(self) -> Vec<Bc> {
		let received = tokio::time::timeout(Duration::from_secs(1), self.received)
			.await
			.expect("MockConnection: an expected request did not come");
		match received {
			Ok(received) => received,
			Err(_) => match self.task.await {
				Err(e) if e.is_panic() => std::panic::resume_unwind(e.into_panic()),
				_ => panic!("MockConnection: the client closed before the last expected request"),
			},
		}
	}
}

/// Pushes messages that the client did not request, such as binary chunks.
#[derive(Clone)]
pub struct MockInjector {
	tx: Sender<Result<Bc>>,
}

impl MockInjector {
	/// Push one message. Without a subscriber for its `msg_id` it is dropped.
	pub async fn push(&self, bc: Bc) {
		let _ = self.tx.send(Ok(bc)).await;
	}
}

impl MockConnection {
	/// An empty builder.
	#[allow(clippy::new_ret_no_self)]
	pub fn new() -> MockConnectionBuilder {
		MockConnectionBuilder::new()
	}

	async fn start(expectations: VecDeque<Expectation>) -> Self {
		let (tx_req, mut rx_req) = channel::<Bc>(64);
		let (tx_reply, rx_reply) = channel::<Result<Bc>>(64);
		let injector_tx = tx_reply.clone();
		let (all_came, received) = oneshot::channel();

		let task = tokio::spawn(async move {
			let mut requests = vec![];
			for expectation in expectations {
				let Some(req) = rx_req.recv().await else {
					return;
				};
				assert_eq!(
					req.meta.msg_id, expectation.msg_id,
					"MockConnection: expected msg_id={} but got msg_id={}",
					expectation.msg_id, req.meta.msg_id
				);
				for reply in (expectation.reply)(&req) {
					let _ = tx_reply.send(Ok(reply)).await;
				}
				requests.push(req);
			}
			let _ = all_came.send(requests);
			if let Some(req) = rx_req.recv().await {
				// Leaving the task closes the reply channel: the client gets `DroppedSubscriber`.
				log::warn!(
					"MockConnection: received req msg_id={} but no expectations left",
					req.meta.msg_id
				);
			}
		});

		let injector = MockInjector { tx: injector_tx };

		let sink: BcConnSink = Box::new(MockSink { tx: tx_req });
		let source: BcConnSource = Box::new(MockSource {
			rx: ReceiverStream::new(rx_reply),
		});

		let conn = BcConnection::new(sink, source)
			.await
			.expect("BcConnection::new over mock channels should not fail");

		MockConnection {
			inner: Arc::new(conn),
			injector,
			script: Some(MockScript { task, received }),
		}
	}

	/// A handle for pushing messages that the client did not request.
	pub fn injector(&self) -> MockInjector {
		self.injector.clone()
	}

	/// The handle that waits for the expected requests; there is one.
	pub fn script(&mut self) -> MockScript {
		self.script.take().expect("script() is called once")
	}

	pub(crate) fn into_arc(self) -> Arc<BcConnection> {
		self.inner
	}
}

struct MockSink {
	tx: Sender<Bc>,
}

impl Sink<Bc> for MockSink {
	type Error = Error;

	fn poll_ready(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<()>> {
		Poll::Ready(Ok(()))
	}

	fn start_send(self: Pin<&mut Self>, item: Bc) -> Result<()> {
		match self.tx.try_send(item) {
			Ok(()) => Ok(()),
			Err(tokio::sync::mpsc::error::TrySendError::Full(_)) => {
				Err(Error::Other("MockSink channel full"))
			}
			Err(tokio::sync::mpsc::error::TrySendError::Closed(_)) => {
				Err(Error::Other("MockSink channel closed"))
			}
		}
	}

	fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<()>> {
		Poll::Ready(Ok(()))
	}

	fn poll_close(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Result<()>> {
		Poll::Ready(Ok(()))
	}
}

struct MockSource {
	rx: ReceiverStream<Result<Bc>>,
}

impl Stream for MockSource {
	type Item = Result<Bc>;

	fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
		Pin::new(&mut self.rx).poll_next(cx)
	}
}

/// A 200 reply to `req` that carries `xml`.
pub fn reply_200_xml(req: &Bc, xml: crate::bc::xml::BcXml) -> Bc {
	Bc::new_from_xml(
		BcMeta {
			msg_id: req.meta.msg_id,
			channel_id: req.meta.channel_id,
			msg_num: req.meta.msg_num,
			stream_type: 0,
			response_code: 200,
			class: 0x6414,
		},
		xml,
	)
}

/// A 200 reply to `req` with the literal XML `block`.
#[cfg(test)]
pub(crate) fn reply_200_block(req: &Bc, block: &str) -> Bc {
	let body = format!("<body>{block}</body>");
	reply_200_xml(req, BcXml::try_parse(body.as_bytes()).expect(block))
}

/// A camera that answers `get` with the settings `block` and must then get `want` in a `set`
#[cfg(test)]
pub(crate) async fn settings_camera(
	(get, block): (u32, &'static str),
	(set, want): (u32, String),
) -> BcCamera {
	MockConnection::new()
		.expect_msg(get)
		.reply_with(move |req| reply_200_block(req, block))
		.expect_msg(set)
		.reply_with(move |req| {
			assert_eq!(sent_block(req), want);
			reply_200_empty(req)
		})
		.camera(&[])
		.await
}

/// The XML in the `<body>` of a request
#[cfg(test)]
pub(crate) fn sent_block(req: &Bc) -> String {
	let xml = String::from_utf8(inspect_xml(req).serialize(vec![]).unwrap()).unwrap();
	let (_, body) = xml.split_once("<body>").unwrap();
	body.strip_suffix("</body>").unwrap().to_string()
}

/// A 200 reply to `req` without a payload.
pub fn reply_200_empty(req: &Bc) -> Bc {
	Bc {
		meta: BcMeta {
			msg_id: req.meta.msg_id,
			channel_id: req.meta.channel_id,
			msg_num: req.meta.msg_num,
			stream_type: 0,
			response_code: 200,
			class: 0x6414,
		},
		body: BcBody::ModernMsg(ModernMsg {
			extension: None,
			payload: None,
		}),
	}
}

/// A reply to `req` with response code `code` and no payload.
pub fn reply_err_code(req: &Bc, code: u16) -> Bc {
	Bc {
		meta: BcMeta {
			msg_id: req.meta.msg_id,
			channel_id: req.meta.channel_id,
			msg_num: req.meta.msg_num,
			stream_type: 0,
			response_code: code,
			class: 0x6414,
		},
		body: BcBody::ModernMsg(ModernMsg {
			extension: None,
			payload: None,
		}),
	}
}
