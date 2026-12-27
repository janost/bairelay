//! Scripted request and reply harness that drives `BcCamera` methods without a socket.
//! Not for long-running subscriptions with pushes or for socket failures.

use std::collections::VecDeque;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use futures::sink::Sink;
use futures::stream::Stream;
use tokio::sync::mpsc::{Sender, channel};
use tokio::task::JoinHandle;
use tokio_stream::wrappers::ReceiverStream;

use super::{BcConnSink, BcConnSource, BcConnection};
use crate::Error;
use crate::Result;
use crate::bc::model::*;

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
}

/// An expected request that still needs its reply.
pub struct PendingReply {
	builder: MockConnectionBuilder,
	msg_id: u32,
}

impl PendingReply {
	/// Reply with what `f` builds from the request.
	pub fn reply_with<F>(mut self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc) -> Bc + Send + Sync + 'static,
	{
		let reply: ReplyFn = Box::new(move |bc| vec![f(bc)]);
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply,
		});
		self.builder
	}

	/// The camera takes the request and never answers.
	pub fn reply_none(mut self) -> MockConnectionBuilder {
		let reply: ReplyFn = Box::new(|_| vec![]);
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply,
		});
		self.builder
	}

	/// Reply with what `f` builds from the request, or not at all on `None`.
	pub fn reply_with_opt<F>(mut self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc) -> Option<Bc> + Send + Sync + 'static,
	{
		let reply: ReplyFn = Box::new(move |bc| match f(bc) {
			Some(r) => vec![r],
			None => vec![],
		});
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply,
		});
		self.builder
	}

	/// Several replies in order, as for `get_snapshot`: the XML, then binary chunks with other
	/// `msg_num`s on the same `msg_id`.
	pub fn reply_with_many<F>(mut self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc) -> Vec<Bc> + Send + Sync + 'static,
	{
		let reply: ReplyFn = Box::new(f);
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply,
		});
		self.builder
	}

	/// Like [`reply_with`](Self::reply_with), with the request's `BcXml` for `f` to check.
	/// Panics if the request carries no `BcXml`.
	pub fn reply_with_xml<F>(mut self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc, &crate::bc::xml::BcXml) -> Bc + Send + Sync + 'static,
	{
		let reply: ReplyFn = Box::new(move |bc| {
			let xml = inspect_xml(bc);
			vec![f(bc, xml)]
		});
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply,
		});
		self.builder
	}

	/// Like [`reply_with_xml`](Self::reply_with_xml), and `None` suppresses the reply.
	pub fn reply_with_xml_opt<F>(mut self, f: F) -> MockConnectionBuilder
	where
		F: FnOnce(&Bc, &crate::bc::xml::BcXml) -> Option<Bc> + Send + Sync + 'static,
	{
		let reply: ReplyFn = Box::new(move |bc| {
			let xml = inspect_xml(bc);
			match f(bc, xml) {
				Some(r) => vec![r],
				None => vec![],
			}
		});
		self.builder.expectations.push_back(Expectation {
			msg_id: self.msg_id,
			reply,
		});
		self.builder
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
	_mux: Arc<Mutex<Option<JoinHandle<()>>>>,
	injector: MockInjector,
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

	async fn start(mut expectations: VecDeque<Expectation>) -> Self {
		let (tx_req, mut rx_req) = channel::<Bc>(64);
		let (tx_reply, rx_reply) = channel::<Result<Bc>>(64);
		let injector_tx = tx_reply.clone();

		let mux = tokio::spawn(async move {
			while let Some(req) = rx_req.recv().await {
				let expectation = match expectations.pop_front() {
					Some(e) => e,
					None => {
						// Leaving the task closes the reply channel: the client gets `DroppedSubscriber`.
						log::warn!(
							"MockConnection: received req msg_id={} but no expectations left",
							req.meta.msg_id
						);
						break;
					}
				};
				assert_eq!(
					req.meta.msg_id, expectation.msg_id,
					"MockConnection: expected msg_id={} but got msg_id={}",
					expectation.msg_id, req.meta.msg_id
				);
				let replies = (expectation.reply)(&req);
				let mut closed = false;
				for reply in replies {
					if tx_reply.send(Ok(reply)).await.is_err() {
						closed = true;
						break;
					}
				}
				if closed {
					break;
				}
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
			_mux: Arc::new(Mutex::new(Some(mux))),
			injector,
		}
	}

	/// A handle for pushing messages that the client did not request.
	pub fn injector(&self) -> MockInjector {
		self.injector.clone()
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
) -> crate::bc_protocol::BcCamera {
	let mock = MockConnection::new()
		.expect_msg(get)
		.reply_with(move |req| reply_200_block(req, block))
		.expect_msg(set)
		.reply_with(move |req| {
			assert_eq!(sent_block(req), want);
			reply_200_empty(req)
		})
		.build()
		.await;
	crate::bc_protocol::BcCamera::from_mock_connection(mock).await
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

#[cfg(test)]
mod tests {
	use super::*;
	use crate::bc_protocol::BcCamera;

	#[tokio::test]
	async fn builder_default_and_reply_with_opt_some_returns_reply() {
		let builder: MockConnectionBuilder = MockConnectionBuilder::default();
		let mock = builder
			.expect_msg(1)
			.reply_with_opt(|req| Some(reply_200_empty(req)))
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let msg_num = cam.new_message_num();
		let mut sub = conn.subscribe(1, msg_num).await.unwrap();
		let req = Bc {
			meta: BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};
		sub.send(req).await.unwrap();
		let reply = sub.recv().await.unwrap();
		assert_eq!(reply.meta.response_code, 200);
	}

	#[tokio::test]
	async fn reply_with_opt_none_returns_no_reply() {
		let mock = MockConnection::new()
			.expect_msg(1)
			.reply_with_opt(|_req| None)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let msg_num = cam.new_message_num();
		let mut sub = conn.subscribe(1, msg_num).await.unwrap();
		let req = Bc {
			meta: BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};
		sub.send(req).await.unwrap();
		let res = tokio::time::timeout(std::time::Duration::from_millis(50), sub.recv()).await;
		assert!(res.is_err(), "expected no reply");
	}

	#[tokio::test]
	async fn duplicate_handle_msg_is_rejected_and_connection_survives() {
		let mock = MockConnection::new()
			.expect_msg(1)
			.reply_with(reply_200_empty)
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		conn.handle_msg(42, |_bc| Box::pin(async { None }))
			.await
			.unwrap();
		let err = conn
			.handle_msg(42, |_bc| Box::pin(async { None }))
			.await
			.expect_err("second handler for the same msg_id");
		assert!(matches!(
			err,
			Error::SimultaneousSubscriptionId { msg_id: 42 }
		));

		let msg_num = cam.new_message_num();
		let mut sub = conn.subscribe(1, msg_num).await.unwrap();
		sub.send(Bc::new(
			BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			None,
			None,
		))
		.await
		.unwrap();
		assert_eq!(sub.recv().await.unwrap().meta.response_code, 200);
	}

	#[tokio::test]
	async fn reply_with_many_emits_sequence() {
		let mock = MockConnection::new()
			.expect_msg(1)
			.reply_with_many(|req| vec![reply_200_empty(req), reply_err_code(req, 500)])
			.build()
			.await;
		let cam = BcCamera::from_mock_connection(mock).await;
		let conn = cam.get_connection();
		let msg_num = cam.new_message_num();
		let mut sub = conn.subscribe(1, msg_num).await.unwrap();
		let req = Bc {
			meta: BcMeta {
				msg_id: 1,
				channel_id: 0,
				msg_num,
				stream_type: 0,
				response_code: 0,
				class: 0x6414,
			},
			body: BcBody::ModernMsg(ModernMsg::default()),
		};
		sub.send(req).await.unwrap();
		let first = sub.recv().await.unwrap();
		assert_eq!(first.meta.response_code, 200);
		let second = sub.recv().await.unwrap();
		assert_eq!(second.meta.response_code, 500);
	}
}
