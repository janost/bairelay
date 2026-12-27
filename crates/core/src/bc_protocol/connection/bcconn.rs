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
use tokio_util::sync::CancellationToken;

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
	cancel: CancellationToken,
	/// Done once the end of the connection is logged, or needs no log line.
	lost: Arc<Once>,
}

impl BcConnection {
	pub async fn new(mut sink: BcConnSink, mut source: BcConnSource) -> Result<BcConnection> {
		let (sinker, sinker_rx) = channel::<Result<Bc>>(100);
		let cancel = CancellationToken::new();

		let (poll_commander, poll_commanded) = channel(200);
		let mut poller = Poller {
			subscribers: Default::default(),
			sink: sinker.clone(),
			receiver: ReceiverStream::new(poll_commanded),
		};

		let mut rx_thread = JoinSet::<Result<()>>::new();
		let thread_poll_commander = poll_commander.clone();
		let thread_cancel = cancel.clone();
		let read = async move {
			tokio::select! {
				_ = thread_cancel.cancelled() => {
					Result::Ok(())
				},
				v = async {
					let sender = thread_poll_commander;
					while let Some(bc) = source.next().await {
						sender.send(PollCommand::Bc(Box::new(bc))).await?;
					}
					// Subscribers must fail on a clean EOF too, instead of waiting on a dead socket.
					sender
						.send(PollCommand::Bc(Box::new(Err(Error::DroppedConnection))))
						.await?;
					Result::Ok(())
				} => v
			}
		};
		rx_thread.spawn(read.in_current_span());

		let lost = Arc::new(Once::new());
		let write_lost = Arc::clone(&lost);
		let thread_cancel = cancel.clone();
		let write = async move {
			tokio::select! {
				_ = thread_cancel.cancelled() => Result::Ok(()),
				v = async {
					let mut stream = ReceiverStream::new(sinker_rx);
					while let Some(packet) = stream.next().await {
						sink.send(packet?).await?;
					}
					Ok(())
				} => {
					log_lost(&write_lost, &thread_cancel, &v);
					v
				}
			}
		};
		rx_thread.spawn(write.in_current_span());

		let route_lost = Arc::clone(&lost);
		let thread_cancel = cancel.clone();
		let route = async move {
			tokio::select! {
				_ = thread_cancel.cancelled() => Result::Ok(()),
				v = poller.run() => {
					trace!("Polling has ended");
					log_lost(&route_lost, &thread_cancel, &v);
					v
				}
			}
		};
		rx_thread.spawn(route.in_current_span());

		Ok(BcConnection {
			sink: sinker,
			poll_commander,
			rx_thread: RwLock::new(rx_thread),
			cancel,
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
		// Cancel first: awaiting a send into a full command channel would
		// stall shutdown behind the very backlog it is meant to clear.
		self.cancel.cancel();
		let _ = self.poll_commander.try_send(PollCommand::Disconnect);
		let mut locked_threads = self.rx_thread.write().await;
		while locked_threads.join_next().await.is_some() {}
		Ok(())
	}

	#[cfg(test)]
	pub(crate) async fn task_count(&self) -> usize {
		self.rx_thread.read().await.len()
	}
}

impl Drop for BcConnection {
	fn drop(&mut self) {
		log::trace!("Drop BcConnection");
		self.cancel.cancel();

		let poll_commander = self.poll_commander.clone();
		// `Handle::current` would panic in a Drop outside a runtime, and abort during an unwind.
		let Ok(handle) = tokio::runtime::Handle::try_current() else {
			log::trace!("Drop BcConnection: no runtime; skipping cleanup spawn");
			return;
		};
		let _gt = handle.enter();
		let mut threads = std::mem::take(&mut self.rx_thread);
		tokio::task::spawn(async move {
			let _ = poll_commander.try_send(PollCommand::Disconnect);
			let locked_threads = threads.get_mut();
			while locked_threads.join_next().await.is_some() {}
			log::trace!("Dropped BcConnection");
		});
	}
}

/// Logs why the connection ended: only the first reason, and none after we closed it ourselves.
fn log_lost(logged: &Once, cancel: &CancellationToken, ended: &Result<()>) {
	if let Err(e) = ended
		&& !cancel.is_cancelled()
	{
		logged.call_once(|| warn!("Connection to the camera lost: {e}"));
	}
}

enum PollCommand {
	Bc(Box<Result<Bc>>),
	AddHandler(u32, Box<MsgHandler>, oneshot::Sender<Result<()>>),
	AddSubscriber(u32, Option<u16>, Sender<Result<Bc>>),
	Disconnect,
}

impl std::fmt::Debug for PollCommand {
	fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
		match self {
			PollCommand::Bc(_) => f.write_str("PollCommand::Bc"),
			PollCommand::AddHandler(..) => f.write_str("PollCommand::AddHandler"),
			PollCommand::AddSubscriber(_, _, _) => f.write_str("PollCommand::AddSubscriber"),
			PollCommand::Disconnect => f.write_str("PollCommand::Disconnect"),
		}
	}
}

struct Poller {
	subscribers: Subscriber,
	sink: Sender<Result<Bc>>,
	receiver: ReceiverStream<PollCommand>,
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
				PollCommand::Disconnect => {
					return Err(Error::ConnectionShutdown);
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

			// `select!` picks at random between our cancel and the end of the poller.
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
