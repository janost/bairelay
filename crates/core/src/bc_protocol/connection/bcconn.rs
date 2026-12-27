use super::BcSubscription;
use crate::{Error, Result, bc::model::*};
use futures::sink::{Sink, SinkExt};
use futures::stream::{Stream, StreamExt};
use log::*;
use std::collections::BTreeMap;
use std::collections::btree_map::Entry;
use std::sync::{Arc, Once};
use tokio::sync::mpsc::{Sender, channel, error::TrySendError};
use tokio::sync::oneshot;
use tokio_stream::wrappers::ReceiverStream;

use tokio::{sync::RwLock, task::JoinSet};
use tracing::Instrument;

type MsgHandler = dyn Fn(&Bc) -> Option<Bc> + Send + Sync;

#[derive(Default)]
struct Subscriber {
	/// By message id, then number. `None` becomes the number of the first message that arrives.
	num: BTreeMap<u32, BTreeMap<Option<u16>, Sender<Result<Bc>>>>,
	id: BTreeMap<u32, Box<MsgHandler>>,
}

pub(crate) type BcConnSink = Box<dyn Sink<Bc, Error = Error> + Send + Sync + Unpin>;
pub(crate) type BcConnSource = Box<dyn Stream<Item = Result<Bc>> + Send + Sync + Unpin>;

/// Routes incoming messages to one subscriber per (message id, message number).
pub struct BcConnection {
	sink: Sender<Result<Bc>>,
	poll_commander: Sender<PollCommand>,
	rx_thread: RwLock<JoinSet<Result<()>>>,
	/// Done once the end of the connection is logged, or needs no log line.
	lost: Arc<Once>,
}

impl BcConnection {
	pub async fn new(mut sink: BcConnSink, mut source: BcConnSource) -> Result<BcConnection> {
		let (sinker, sinker_rx) = channel::<Result<Bc>>(100);

		let (poll_commander, poll_commanded) = channel(200);
		let lost = Arc::new(Once::new());
		let mut poller = Poller {
			subscribers: Default::default(),
			sink: sinker.clone(),
			receiver: ReceiverStream::new(poll_commanded),
			lost: Arc::clone(&lost),
		};

		let mut rx_thread = JoinSet::<Result<()>>::new();
		let sender = poll_commander.clone();
		let read = async move {
			while let Some(bc) = source.next().await {
				sender.send(PollCommand::Bc(Box::new(bc))).await?;
			}
			// Subscribers must fail on a clean EOF too, instead of waiting on a dead socket.
			sender
				.send(PollCommand::Bc(Box::new(Err(Error::DroppedConnection))))
				.await?;
			Ok(())
		};
		rx_thread.spawn(read.in_current_span());

		let write_lost = Arc::clone(&lost);
		let write = async move {
			let mut stream = ReceiverStream::new(sinker_rx);
			let send = async {
				while let Some(packet) = stream.next().await {
					sink.send(packet?).await?;
				}
				Ok(())
			};
			send.await.inspect_err(|e| log_lost(&write_lost, e))
		};
		rx_thread.spawn(write.in_current_span());

		let route = async move {
			let ended = poller.run().await;
			trace!("Polling has ended");
			ended
		};
		rx_thread.spawn(route.in_current_span());

		Ok(BcConnection {
			sink: sinker,
			poll_commander,
			rx_thread: RwLock::new(rx_thread),
			lost,
		})
	}

	pub(super) async fn send(&self, bc: Bc) -> crate::Result<()> {
		self.sink.send(Ok(bc)).await?;
		Ok(())
	}

	pub async fn subscribe(&self, msg_id: u32, msg_num: u16) -> Result<BcSubscription<'_>> {
		let (tx, rx) = channel(100);
		self.poll_commander
			.send(PollCommand::AddSubscriber(msg_id, Some(msg_num), tx))
			.await?;
		Ok(BcSubscription::new(rx, Some(msg_num as u32), self))
	}

	/// Answers messages that the camera starts. `handler` runs in the task that routes every message, so
	/// it must not block. A second one for a `msg_id` gives [`Error::SimultaneousSubscriptionId`].
	pub async fn handle_msg<T>(&self, msg_id: u32, handler: T) -> Result<()>
	where
		T: 'static + Send + Sync + Fn(&Bc) -> Option<Bc>,
	{
		let (reply, added) = oneshot::channel();
		self.poll_commander
			.send(PollCommand::AddHandler(msg_id, Box::new(handler), reply))
			.await?;
		added.await.map_err(|_| Error::DroppedConnection)?
	}

	/// For a reply whose message number the camera picks, such as the jpeg of a snapshot:
	/// the first message with `msg_id` sets the number of the subscription.
	pub async fn subscribe_to_id(&self, msg_id: u32) -> Result<BcSubscription<'_>> {
		let (tx, rx) = channel(100);
		self.poll_commander
			.send(PollCommand::AddSubscriber(msg_id, None, tx))
			.await?;
		Ok(BcSubscription::new(rx, None, self))
	}

	/// The camera may hang up from now on: that is no lost connection.
	pub(crate) fn expect_hang_up(&self) {
		self.lost.call_once(|| {});
	}

	pub async fn shutdown(&self) -> Result<()> {
		self.rx_thread.write().await.shutdown().await;
		Ok(())
	}

	#[cfg(test)]
	pub(crate) async fn task_count(&self) -> usize {
		self.rx_thread.read().await.len()
	}
}

/// Logs why the connection ended: only the first reason, and none after we closed it ourselves. Call
/// it before a command can see the end: whoever sees it may log out at once.
fn log_lost(logged: &Once, why: &Error) {
	logged.call_once(|| warn!("Connection to the camera lost: {why}"));
}

enum PollCommand {
	Bc(Box<Result<Bc>>),
	AddHandler(u32, Box<MsgHandler>, oneshot::Sender<Result<()>>),
	AddSubscriber(u32, Option<u16>, Sender<Result<Bc>>),
}

impl std::fmt::Debug for PollCommand {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			PollCommand::Bc(_) => f.write_str("PollCommand::Bc"),
			PollCommand::AddHandler(..) => f.write_str("PollCommand::AddHandler"),
			PollCommand::AddSubscriber(_, _, _) => f.write_str("PollCommand::AddSubscriber"),
		}
	}
}

struct Poller {
	subscribers: Subscriber,
	sink: Sender<Result<Bc>>,
	receiver: ReceiverStream<PollCommand>,
	lost: Arc<Once>,
}

impl Poller {
	async fn run(&mut self) -> Result<()> {
		while let Some(command) = self.receiver.next().await {
			self.subscribers
				.num
				.iter_mut()
				.for_each(|(_, channels)| channels.retain(|_, channel| !channel.is_closed()));
			self.subscribers
				.num
				.retain(|_, channels| !channels.is_empty());
			match command {
				PollCommand::Bc(boxed_response) => {
					match *boxed_response {
						Ok(response) => {
							let msg_id = response.meta.msg_id;
							let msg_num = response.meta.msg_num;
							log::trace!(
								"Looking for ID: {} with num: {}, in {:?} and {:?}",
								msg_id,
								msg_num,
								self.subscribers.id.keys().to_owned(),
								self.subscribers
									.num
									.iter()
									.map(|(k, v)| (k, v.keys()))
									.collect::<Vec<_>>(),
							);
							match (
								self.subscribers.id.get(&msg_id),
								self.subscribers.num.get_mut(&msg_id), // Both filter first on ID
							) {
								(Some(handler), _) => {
									if let Some(reply) = handler(&response)
										&& let Err(TrySendError::Full(_)) =
											self.sink.try_send(Ok(reply))
									{
										warn!(
											"The send queue is full; dropping a reply to msg_id {msg_id}"
										);
									}
								}
								(None, Some(occ)) => {
									let sender = if let Some(sender) =
										occ.get(&Some(msg_num)).filter(|a| !a.is_closed()).cloned()
									{
										Some(sender)
									} else if let Some(sender) = occ.get(&None).cloned() {
										occ.remove(&None);
										occ.insert(Some(msg_num), sender.clone());
										Some(sender)
									} else if occ
										.get(&Some(msg_num))
										.map(|a| a.is_closed())
										.unwrap_or(false)
									{
										occ.remove(&Some(msg_num));
										None
									} else {
										None
									};
									if let Some(sender) = sender {
										// Never await a subscriber: one stalled consumer would block all the others.
										match sender.try_send(Ok(response)) {
											Ok(()) => {}
											Err(TrySendError::Full(_)) => {
												error!(
													"Subscriber for msg_id {msg_id} (num {msg_num}) is not keeping up; dropping it"
												);
												occ.remove(&Some(msg_num));
											}
											Err(TrySendError::Closed(_)) => {
												occ.remove(&Some(msg_num));
											}
										}
									} else {
										trace!(
											"Ignoring uninteresting message id {} (number: {})",
											msg_id, msg_num
										);
									}
								}
								(None, None) => {
									trace!(
										"Ignoring uninteresting message id {} (number: {})",
										msg_id, msg_num
									);
								}
							}
						}
						Err(e) => {
							log_lost(&self.lost, &e);
							for (msg_id, sub) in &self.subscribers.num {
								for (msg_num, sender) in sub {
									if let Err(TrySendError::Full(_)) =
										sender.try_send(Err(e.clone()))
									{
										// Dropped below; it sees end of stream.
										error!(
											"Subscriber for msg_id {msg_id} (num {msg_num:?}) is full; dropping it without the error"
										);
									}
								}
							}
							self.subscribers.num.clear();
							self.subscribers.id.clear();
							return Err(e);
						}
					}
				}
				PollCommand::AddHandler(msg_id, handler, reply) => {
					// A duplicate is the caller's error, not the connection's:
					// report it back and keep polling.
					let added = match self.subscribers.id.entry(msg_id) {
						Entry::Vacant(vac_entry) => {
							vac_entry.insert(handler);
							Ok(())
						}
						Entry::Occupied(_) => {
							warn!("A handler for msg_id {msg_id} already exists; keeping it");
							Err(Error::SimultaneousSubscriptionId { msg_id })
						}
					};
					let _ = reply.send(added);
				}
				PollCommand::AddSubscriber(msg_id, msg_num, tx) => {
					match self
						.subscribers
						.num
						.entry(msg_id)
						.or_default()
						.entry(msg_num)
					{
						Entry::Vacant(vac_entry) => {
							vac_entry.insert(tx);
						}
						Entry::Occupied(mut occ_entry) => {
							if occ_entry.get().is_closed() {
								occ_entry.insert(tx);
							} else {
								let _ =
									tx.try_send(Err(Error::SimultaneousSubscription { msg_num }));
							}
						}
					};
				}
			}
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests {
	use super::*;
	use futures::sink::drain;
	use std::time::Duration;

	async fn conn() -> (BcConnection, Sender<Result<Bc>>) {
		let (tx, rx) = channel::<Result<Bc>>(1000);
		let sink: BcConnSink = Box::new(drain().sink_map_err(|never| match never {}));
		let source: BcConnSource = Box::new(ReceiverStream::new(rx));
		(BcConnection::new(sink, source).await.unwrap(), tx)
	}

	fn msg(msg_id: u32, msg_num: u16) -> Bc {
		Bc::new(
			BcMeta {
				msg_id,
				channel_id: 0,
				stream_type: 0,
				response_code: 200,
				msg_num,
				class: 0x6414,
			},
			None,
			None,
		)
	}

	#[test]
	fn clean_eof_fails_subscribers_and_is_logged_once() {
		let runtime = tokio::runtime::Builder::new_current_thread()
			.enable_all()
			.build()
			.unwrap();
		let session = async {
			let (lost, tx) = conn().await;
			let mut sub = lost.subscribe(5, 1).await.unwrap();
			drop(tx);
			let got = tokio::time::timeout(Duration::from_secs(2), sub.recv())
				.await
				.expect("subscriber must not hang on EOF");
			assert!(matches!(got, Err(Error::DroppedConnection)), "{got:?}");
			// The keepalive takes this error for a dead link.
			let late = lost.subscribe(6, 1).await.err();
			assert!(matches!(late, Some(Error::TokioBcSendError)), "{late:?}");

			for _ in 0..20 {
				let (closed, _tx) = conn().await;
				closed.shutdown().await.unwrap();
			}
		};
		let ((), logs) = crate::test_logs::capture(|| runtime.block_on(session));
		let lost: Vec<_> = logs.lines().filter(|l| l.starts_with("WARN")).collect();
		assert_eq!(
			lost,
			["WARN Connection to the camera lost: Dropped connection"]
		);
	}

	/// Logs out as soon as it is woken, before the task that woke it goes on.
	struct LogOut(Arc<Once>);

	impl std::task::Wake for LogOut {
		fn wake(self: Arc<Self>) {
			self.0.call_once(|| {});
		}
	}

	#[test]
	fn a_lost_connection_is_logged_before_a_command_sees_it() {
		for reading in [true, false] {
			let runtime = tokio::runtime::Builder::new_current_thread()
				.enable_all()
				.start_paused(true)
				.build()
				.unwrap();
			let session = async {
				let fails = async |(), _| Err(Error::DroppedConnection);
				let sink: BcConnSink = Box::new(Box::pin(futures::sink::unfold((), fails)));
				let (tx, rx) = channel(1);
				let conn = BcConnection::new(sink, Box::new(ReceiverStream::new(rx)));
				let conn = conn.await.unwrap();

				let log_out = Arc::new(LogOut(Arc::clone(&conn.lost))).into();
				let mut context = std::task::Context::from_waker(&log_out);
				let mut sub = conn.subscribe(5, 1).await.unwrap();
				let mut answer = std::pin::pin!(sub.recv());
				let mut closed = std::pin::pin!(conn.sink.closed());
				if reading {
					assert!(answer.as_mut().poll(&mut context).is_pending());
					drop(tx);
				} else {
					assert!(closed.as_mut().poll(&mut context).is_pending());
					conn.send(msg(5, 1)).await.unwrap();
				}
				tokio::time::sleep(Duration::from_secs(1)).await;
				assert!(conn.lost.is_completed());
			};
			let ((), logs) = crate::test_logs::capture(|| runtime.block_on(session));
			assert!(
				logs.contains("camera lost: Dropped connection"),
				"reading: {reading}: {logs}"
			);
		}
	}

	#[tokio::test]
	async fn stalled_subscriber_does_not_block_others() {
		let (conn, tx) = conn().await;
		let mut stalled = conn.subscribe(5, 1).await.unwrap();
		let mut live = conn.subscribe(6, 1).await.unwrap();
		for _ in 0..150 {
			tx.send(Ok(msg(5, 1))).await.unwrap();
		}
		tx.send(Ok(msg(6, 1))).await.unwrap();
		let got = tokio::time::timeout(Duration::from_secs(2), live.recv())
			.await
			.expect("routing blocked behind a full subscriber");
		assert_eq!(got.unwrap().meta.msg_id, 6);

		for _ in 0..100 {
			stalled.recv().await.unwrap();
		}
		assert!(matches!(
			stalled.recv().await,
			Err(Error::DroppedSubscriber)
		));
	}

	#[tokio::test]
	async fn a_second_handler_is_refused_and_the_connection_goes_on() {
		let (conn, tx) = conn().await;
		conn.handle_msg(42, |_| None).await.unwrap();
		let second = conn.handle_msg(42, |_| None).await;
		assert!(
			matches!(
				second,
				Err(Error::SimultaneousSubscriptionId { msg_id: 42 })
			),
			"{second:?}"
		);
		let mut sub = conn.subscribe(1, 7).await.unwrap();
		tx.send(Ok(msg(1, 7))).await.unwrap();
		assert_eq!(sub.recv().await.unwrap().meta.msg_num, 7);
	}
}
