use std::fmt;

use tracing::field::{Field, Visit};
use tracing_subscriber::field::{RecordFields, VisitOutput};
use tracing_subscriber::fmt::FormatFields;
use tracing_subscriber::fmt::format::{DefaultVisitor, Writer};

use crate::oneshot::output::sanitize_display;

/// The default format, with the control characters of each value and message as text. The text of a
/// camera or a client can then not add a line to the log or steer the terminal.
pub struct EscapedFields;

impl<'writer> FormatFields<'writer> for EscapedFields {
	fn format_fields<R: RecordFields>(&self, writer: Writer<'writer>, fields: R) -> fmt::Result {
		let mut visitor = EscapedVisitor(DefaultVisitor::new(writer, true));
		fields.record(&mut visitor);
		visitor.0.finish()
	}
}

struct EscapedVisitor<'a>(DefaultVisitor<'a>);

impl Visit for EscapedVisitor<'_> {
	fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
		let text = sanitize_display(&format!("{value:?}"));
		self.0.record_debug(field, &format_args!("{text}"));
	}
}

#[cfg(test)]
mod tests {
	#[test]
	fn a_text_from_outside_cannot_add_a_line_or_steer_the_terminal() {
		const HOSTILE: &str = "a\u{1b}[2J\u{9b}2J\r\n INFO b";
		const SHOWN: &str = r"a\u{1b}[2J\u{9b}2J\r\n INFO b";
		let logs = crate::test_logs::capture_at(tracing::Level::INFO);
		let span = tracing::info_span!("s", at_start = %HOSTILE, later = tracing::field::Empty);
		span.record("later", tracing::field::display(HOSTILE));
		span.in_scope(
			|| tracing::info!(shown = %HOSTILE, quoted = HOSTILE, n = 1, "message {HOSTILE}"),
		);
		assert_eq!(
			logs.text(),
			format!(
				" INFO s{{at_start={SHOWN} later={SHOWN}}}: {}: message {SHOWN} shown={SHOWN} quoted=\"{SHOWN}\" n=1\n",
				module_path!()
			)
		);
	}
}
