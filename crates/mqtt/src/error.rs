use thiserror::Error;

#[derive(Debug, Error)]
pub enum MqttError {
	#[error("MQTT publish error: {0}")]
	PublishError(String),

	#[error("MQTT subscribe error: {0}")]
	SubscribeError(String),

	#[error("invalid configuration: {0}")]
	ConfigError(String),
}
