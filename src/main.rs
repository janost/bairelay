#![cfg_attr(test, allow(clippy::disallowed_methods))]

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use clap::Parser;
use tokio_util::sync::CancellationToken;
use tracing::info;

use bairelay::bcmedia_dump::BcMediaDumpConfig;
use bairelay::cli::{Cli, Command};
use bairelay::cli_convert::{should_emit_ansi, verbosity_env_filter};
use bairelay::config::{
	warn_deprecated_pause_fields, warn_idle_timeout_below_prune_floor,
	warn_loopback_webhook_advertise, warn_neolink_compat_fields, warn_wire_debug_enabled,
};
use bairelay::local_time::LocalTimer;
use bairelay::mqtt_loop::{
	SHUTDOWN_FANOUT_TIMEOUT, build_broker_config, build_rtsp_users, publish_shutdown_fanout,
	resolve_topic_prefix, run_event_loop,
};
use bairelay::orchestrator::Orchestrator;
use bairelay::run_support::{bind_service_listener, camera_names, load_config, resolve_bind_ip};
use bairelay::watchdog::Watchdog;

/// Caps the file descriptors that a flood of connections can use.
const DEFAULT_MAX_RTSP_CONNECTIONS: usize = 256;

const RUNTIME_SHUTDOWN_TIMEOUT: Duration = Duration::from_millis(500);

fn main() -> Result<()> {
	// Before the runtime starts: `time` refuses to read the local offset once there are threads.
	bairelay::local_time::init();

	let rt = tokio::runtime::Builder::new_multi_thread()
		.enable_all()
		.build()?;
	let result = rt.block_on(async_main());
	// A plain drop waits for blocking-pool threads, and a hung `getaddrinfo` would hold the exit.
	rt.shutdown_timeout(RUNTIME_SHUTDOWN_TIMEOUT);
	result
}

async fn async_main() -> Result<()> {
	let cli = Cli::parse();

	// stdout carries the --json and JPEG output of the one-shots.
	let ansi = should_emit_ansi(
		std::io::IsTerminal::is_terminal(&std::io::stderr()),
		std::env::var_os("NO_COLOR").is_some(),
	);
	tracing_subscriber::fmt()
		.with_writer(std::io::stderr)
		.with_ansi(ansi)
		.with_timer(LocalTimer)
		.with_env_filter(verbosity_env_filter(
			cli.verbose,
			std::env::var("RUST_LOG").ok().as_deref(),
		))
		.init();

	// Before the one-shots: `is_oneshot` is true for this command too, but it has no camera.
	if let Command::RenderHassioConfig {
		options_json,
		overlay,
		mqtt_host,
		mqtt_port,
		mqtt_user,
		mqtt_pass,
		mqtt_ssl,
		output,
	} = &cli.command
	{
		if let Err(e) = bairelay::hassio::cmd::run(
			options_json,
			overlay.as_deref(),
			mqtt_host.clone(),
			*mqtt_port,
			mqtt_user.clone(),
			mqtt_pass.clone(),
			*mqtt_ssl,
			output.as_deref(),
		) {
			eprintln!("{e}");
			std::process::exit(1);
		}
		return Ok(());
	}

	if cli.is_oneshot() {
		let code = bairelay::run_support::run_oneshot(&cli).await;
		std::process::exit(code);
	}

	info!(version = %env!("CARGO_PKG_VERSION"), "bairelay starting");

	let config_path = cli.config_path();
	let config = load_config(config_path)?;

	warn_deprecated_pause_fields(&config);
	warn_neolink_compat_fields(&config);
	warn_wire_debug_enabled(&config);
	warn_loopback_webhook_advertise(&config);
	warn_idle_timeout_below_prune_floor(&config);

	info!(
		cameras = config.cameras.len(),
		config = %config_path.display(),
		"Loaded configuration"
	);

	let token = CancellationToken::new();

	let topic_prefix = resolve_topic_prefix(&config);

	// rustls panics on first use when a dependency enables a second crypto provider, so name one here.
	bairelay_rtsp::server::install_crypto_provider();
	// Only in the MQTT modes: a broken `[mqtt]` must not stop `rtsp`.
	let broker_config = if cli.wants_mqtt() {
		build_broker_config(&config).context("Invalid [mqtt] configuration")?
	} else {
		None
	};
	let mqtt_client = match (broker_config, cli.wants_mqtt()) {
		(Some(broker_config), true) => {
			// A broker drops the older session when two processes use the same id.
			let suffix = bairelay_neolink_core::ha_webhook::random_hex_token();
			let client_id = format!("bairelay-{}", &suffix[..8]);
			let (client, event_loop) =
				bairelay_mqtt::connect(&broker_config, &client_id, &topic_prefix)
					.context("Failed to create MQTT client")?;
			info!(broker = %broker_config.broker_addr, port = broker_config.port, prefix = %topic_prefix, client_id = %client_id, "MQTT client created");
			Some((client, event_loop))
		}
		_ => None,
	};

	let (mqtt_shared, mqtt_event_loop) = match mqtt_client {
		Some((client, event_loop)) => (Some(client), Some(event_loop)),
		None => (None, None),
	};

	let rtsp_bind_addr = config.bind_addr.clone();
	let rtsp_bind_port = config.bind_port;
	let stream_prune_grace = Duration::from_secs(config.stream_prune_grace_secs);
	let rtsp_users = build_rtsp_users(&config);

	let tls_loaded: Option<bairelay::tls_load::LoadedTls> =
		if let Some(ref cert_path) = config.certificate {
			Some(
				bairelay::tls_load::load_server_tls(
					cert_path,
					config.tls_client_auth,
					config.tls_client_ca.as_deref(),
				)
				.context("loading TLS config")?,
			)
		} else {
			None
		};
	let tls_bind_port = config
		.tls_bind_port
		.unwrap_or(bairelay::config::DEFAULT_TLS_BIND_PORT);

	let bcmedia_dump = cli
		.dump_bcmedia_path()
		.map(|p| Arc::new(BcMediaDumpConfig::new(p.to_path_buf())));
	if let Some(ref cfg) = bcmedia_dump {
		info!(
			root = %cfg.root.display(),
			"BcMedia capture enabled (opt-in); packets will be mirrored for every active stream"
		);
	}

	let discovery_publisher = match (&mqtt_shared, config.mqtt.as_ref()) {
		(Some(client), Some(mqtt_cfg)) => mqtt_cfg.discovery.as_ref().map(|d| {
			info!(
				ha_topic = %d.topic,
				features = d.features.len(),
				"HA MQTT discovery enabled"
			);
			bairelay_mqtt::DiscoveryPublisher::new(
				client.clone(),
				topic_prefix.clone(),
				d.topic.clone(),
				d.features.clone(),
				env!("CARGO_PKG_VERSION").to_string(),
			)
		}),
		_ => None,
	};

	let camera_names_list: Vec<String> = camera_names(&config);
	let orchestrator = Orchestrator::with_bcmedia_dump_and_discovery(
		config,
		token.clone(),
		mqtt_shared.clone(),
		bcmedia_dump,
		discovery_publisher,
	);
	info!("Managing {} camera(s)", orchestrator.camera_count());

	// Ends ConnAck handling at the signal, so that a reconnect publishes nothing after the fan-out.
	// The whole order: docs/implementation.md, "Shutdown ordering".
	let connack_stop = token.child_token();
	{
		let shutdown_token = token.clone();
		let shutdown_connack_stop = connack_stop.clone();
		let shutdown_mqtt = mqtt_shared.clone();
		let shutdown_prefix = topic_prefix.clone();
		let shutdown_cameras = orchestrator.cameras_arc();
		let shutdown_requested = bairelay::shutdown_signal::requested();
		tokio::spawn(async move {
			let signal = shutdown_requested.await;
			info!(signal, "Shutdown requested, shutting down...");
			bairelay::shutdown_signal::force_exit_on_next(
				bairelay::oneshot::classify::EXIT_INTERRUPTED,
			);
			shutdown_connack_stop.cancel();

			// A single publish can wait longer than this for a slot in the request queue.
			if let Some(ref mqtt) = shutdown_mqtt {
				let result = tokio::time::timeout(
					SHUTDOWN_FANOUT_TIMEOUT,
					publish_shutdown_fanout(
						&camera_names_list,
						&shutdown_cameras,
						mqtt,
						&shutdown_prefix,
					),
				)
				.await;
				if result.is_err() {
					tracing::warn!(
						"MQTT shutdown publishes timed out after 2s; broker may be unreachable — proceeding with cancel"
					);
				}

				// Lets the event loop send what is queued.
				tokio::time::sleep(Duration::from_millis(200)).await;
			}

			shutdown_token.cancel();
		});
	}

	// Not a child of `token`: camera teardown still publishes `disconnected`, so MQTT stops last.
	let mqtt_cancel = CancellationToken::new();

	let mqtt_task = if let Some(event_loop) = mqtt_event_loop {
		let cameras_for_mqtt = orchestrator.cameras_arc();
		let mqtt_for_dispatch = mqtt_shared
			.clone()
			.expect("mqtt_shared must exist when event_loop exists");
		let cancel = mqtt_cancel.clone();
		let prefix = topic_prefix.clone();
		Some(tokio::spawn(async move {
			run_event_loop(
				event_loop,
				cameras_for_mqtt,
				mqtt_for_dispatch,
				prefix,
				cancel,
				connack_stop,
			)
			.await;
		}))
	} else {
		None
	};

	let mut sup = bairelay::supervisor::Supervisor::new(token.clone());

	let watchdog = Watchdog::new(Duration::from_secs(30), stream_prune_grace, token.clone());
	let cameras_ref = orchestrator.cameras_arc();
	sup.spawn("watchdog", move |_cancel| async move {
		watchdog.run(cameras_ref).await;
	});

	// The startup wake also detects each camera's capabilities, and HA discovery waits for those.
	{
		let cameras = orchestrator.cameras_arc();
		sup.spawn("startup_wake", move |cancel| async move {
			bairelay::startup_wake::warm_last_frame_buffers(&cameras, cancel).await;
		});
	}

	// Bound here, not in the spawned task, so a port conflict stops startup before "started" is logged.
	if cli.wants_rtsp() {
		let provider: Arc<dyn bairelay_rtsp::provider::StreamProvider> = Arc::new(
			bairelay::camera_provider::CameraProvider::new(orchestrator.cameras_arc()),
		);

		if rtsp_bind_port > 0 {
			let bind = format!("{}:{}", rtsp_bind_addr, rtsp_bind_port)
				.parse::<std::net::SocketAddr>()
				.with_context(|| {
					format!("Invalid bind address {}:{}", rtsp_bind_addr, rtsp_bind_port)
				})?;
			let listener = tokio::net::TcpListener::bind(bind).await.with_context(|| {
				format!("RTSP bind failed on {}:{}", rtsp_bind_addr, rtsp_bind_port)
			})?;
			let server_config = bairelay_rtsp::server::ServerConfig {
				bind,
				realm: "bairelay".to_string(),
				users: rtsp_users.clone(),
				tls: None,
				max_connections: Some(DEFAULT_MAX_RTSP_CONNECTIONS),
			};
			let provider_plain = Arc::clone(&provider);
			sup.spawn("rtsp", move |cancel| async move {
				if let Err(e) = bairelay_rtsp::server::RtspServer::serve_with_listener(
					listener,
					server_config,
					provider_plain,
					cancel,
				)
				.await
				{
					tracing::error!(error = %e, "RTSP server exited");
				}
			});
			info!(
				"RTSP server started on {}:{}",
				rtsp_bind_addr, rtsp_bind_port
			);
		}

		if let Some(loaded) = tls_loaded {
			let tls_bind = format!("{}:{}", rtsp_bind_addr, tls_bind_port)
				.parse::<std::net::SocketAddr>()
				.with_context(|| {
					format!(
						"Invalid TLS bind address {}:{}",
						rtsp_bind_addr, tls_bind_port
					)
				})?;
			let listener = tokio::net::TcpListener::bind(tls_bind)
				.await
				.with_context(|| {
					format!("RTSPS bind failed on {}:{}", rtsp_bind_addr, tls_bind_port)
				})?;
			let server_config = bairelay_rtsp::server::ServerConfig {
				bind: tls_bind,
				realm: "bairelay".to_string(),
				users: rtsp_users,
				tls: Some(loaded.tls_config),
				max_connections: Some(DEFAULT_MAX_RTSP_CONNECTIONS),
			};
			let provider_tls = Arc::clone(&provider);
			sup.spawn("rtsps", move |cancel| async move {
				if let Err(e) = bairelay_rtsp::server::RtspServer::serve_with_listener(
					listener,
					server_config,
					provider_tls,
					cancel,
				)
				.await
				{
					tracing::error!(error = %e, "RTSP TLS server exited");
				}
			});
			info!(
				"RTSP TLS (rtsps://) server started on {}:{}",
				rtsp_bind_addr, tls_bind_port
			);
		}
	}

	// Shared: the wake server fills it, the push listener looks up the sender of a push in it.
	{
		let registry = bairelay_wake_server::make_registry();

		if let Some(ws_block) = orchestrator
			.wake_server_config()
			.cloned()
			.filter(|w| w.enable)
		{
			let bind_ip: std::net::IpAddr = rtsp_bind_addr
				.parse()
				.with_context(|| format!("Invalid wake-server bind IP {}", rtsp_bind_addr))?;
			let uids = orchestrator
				.cameras()
				.filter_map(|c| c.config().uid.clone());
			let runtime =
				bairelay_wake_server::config::RuntimeConfig::from_block(&ws_block, bind_ip, uids)
					.map_err(|e| anyhow::anyhow!("[wake_server] {e}"))?;
			let middleman_addr = std::net::SocketAddr::new(runtime.bind, runtime.middleman_port);
			let register_addr = std::net::SocketAddr::new(runtime.bind, runtime.register_port);
			let middleman_sock = tokio::net::UdpSocket::bind(middleman_addr)
				.await
				.with_context(|| format!("wake server bind failed on {}", middleman_addr))?;
			let register_sock = tokio::net::UdpSocket::bind(register_addr)
				.await
				.with_context(|| format!("wake server bind failed on {}", register_addr))?;
			let middleman_port = runtime.middleman_port;
			let register_port = runtime.register_port;
			let registry_for_server = registry.clone();
			sup.spawn("wake_server", move |cancel| async move {
				if let Err(e) = bairelay_wake_server::run_with_sockets(
					runtime,
					registry_for_server,
					middleman_sock,
					register_sock,
					cancel,
				)
				.await
				{
					tracing::error!(error = %e, "wake server exited with error");
				}
			});
			info!(
				bind = %rtsp_bind_addr,
				middleman_port,
				register_port,
				"Wake server started"
			);
		}

		if let Some(pl_block) = orchestrator
			.push_listener_config()
			.cloned()
			.filter(|p| p.enable)
		{
			let bind_addr = resolve_bind_ip(
				"push_listener_addr",
				pl_block.push_listener_addr.as_deref(),
				&rtsp_bind_addr,
			)?;
			// 80 s is the wake server's own default.
			let stale_after = orchestrator
				.wake_server_config()
				.map(|w| std::time::Duration::from_millis(w.stale_after_ms))
				.unwrap_or_else(|| std::time::Duration::from_millis(80_000));
			let cfg = bairelay::push_listener::RuntimeConfig {
				bind_addr,
				bind_port: pl_block.push_listener_port,
				motion_wake_hold: std::time::Duration::from_secs_f64(
					pl_block.motion_wake_hold_secs,
				),
				stale_after,
			};
			let listener =
				bind_service_listener("push listener", bind_addr, pl_block.push_listener_port)
					.await?;
			let registry_for_pl = registry.clone();
			let cameras_for_pl = orchestrator.cameras_arc();
			let mqtt_for_pl = orchestrator.mqtt_client().cloned();
			let prefix_for_pl = orchestrator.topic_prefix().to_string();
			let bind_port_log = pl_block.push_listener_port;
			let hold_log = cfg.motion_wake_hold.as_secs_f64();
			sup.spawn("push_listener", move |cancel| {
				bairelay::push_listener::run_with_listener(
					listener,
					cfg,
					registry_for_pl,
					cameras_for_pl,
					mqtt_for_pl,
					prefix_for_pl,
					cancel,
				)
			});
			info!(
				bind = %bind_addr,
				port = bind_port_log,
				motion_wake_hold_secs = hold_log,
				"Push listener started"
			);
		}

		if let Some(wh_block) = orchestrator.webhook_config().cloned().filter(|w| w.enable) {
			let bind_addr = resolve_bind_ip(
				"webhook_addr",
				wh_block.webhook_addr.as_deref(),
				&rtsp_bind_addr,
			)?;
			let listener =
				bind_service_listener("webhook listener", bind_addr, wh_block.webhook_port).await?;
			let cameras_for_wh = orchestrator.cameras_arc();
			let mqtt_for_wh = orchestrator.mqtt_client().cloned();
			let prefix_for_wh = orchestrator.topic_prefix().to_string();
			let hold =
				bairelay::webhook_listener::WebhookTarget::from_config(&wh_block, &rtsp_bind_addr)?
					.hold();
			sup.spawn("webhook_listener", move |cancel| async move {
				bairelay::webhook_listener::run_with_listener(
					listener,
					cameras_for_wh,
					mqtt_for_wh,
					prefix_for_wh,
					hold,
					cancel,
				)
				.await;
			});
			info!(
				bind = %bind_addr,
				port = wh_block.webhook_port,
				"Webhook listener started"
			);
		}
	}

	orchestrator.run().await;

	sup.shutdown(Duration::from_secs(2)).await;

	// Bounded: a wedged broker connection must not hold the exit.
	if let Some(handle) = mqtt_task {
		mqtt_cancel.cancel();
		let _ = tokio::time::timeout(Duration::from_secs(2), handle).await;
	}

	info!("Shutdown complete");

	Ok(())
}
