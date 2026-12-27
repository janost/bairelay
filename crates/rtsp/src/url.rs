//! Percent-encoding is not decoded: camera names are limited to `[A-Za-z0-9_-]`.

use std::fmt;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum StreamKind {
	Main,
	Sub,
	/// Balanced stream; falls back to Sub if unsupported.
	Extern,
}

impl fmt::Display for StreamKind {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			StreamKind::Main => f.write_str("main"),
			StreamKind::Sub => f.write_str("sub"),
			StreamKind::Extern => f.write_str("extern"),
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedPath {
	pub camera: String,
	pub stream: StreamKind,
}

/// Path and query. The query stays in, so that a digest for one query is not valid for another.
pub(crate) fn uri_path(uri: &str) -> &str {
	if let Some(scheme_end) = uri.find("://") {
		let after = &uri[scheme_end + 3..];
		match after.find('/') {
			Some(path_start) => &after[path_start..],
			None => "/",
		}
	} else {
		uri
	}
}

/// Cuts one trailing `/` and one `trackID=N` segment off, and returns N.
pub(crate) fn split_track(path: &str) -> (&str, Option<u32>) {
	let path = path.strip_suffix('/').unwrap_or(path);
	path.rsplit_once('/')
		.and_then(|(base, last)| Some((base, last.strip_prefix("trackID=")?.parse().ok()?)))
		.map_or((path, None), |(base, track)| (base, Some(track)))
}

pub fn resolve(path: &str) -> Option<ResolvedPath> {
	let trimmed = path.trim_start_matches('/').trim_end_matches('/');
	if trimmed.is_empty() {
		return None;
	}
	let parts: Vec<&str> = trimmed.split('/').collect();
	match parts.as_slice() {
		[cam] => Some(ResolvedPath {
			camera: (*cam).to_string(),
			stream: StreamKind::Main,
		}),
		[cam, suffix] => {
			let stream = parse_stream_suffix(suffix)?;
			Some(ResolvedPath {
				camera: (*cam).to_string(),
				stream,
			})
		}
		_ => None,
	}
}

fn parse_stream_suffix(s: &str) -> Option<StreamKind> {
	match s.to_ascii_lowercase().as_str() {
		"main" | "mainstream" => Some(StreamKind::Main),
		"sub" | "substream" => Some(StreamKind::Sub),
		"extern" | "externstream" => Some(StreamKind::Extern),
		_ => None,
	}
}

#[cfg(test)]
mod tests {
	use super::*;

	#[test]
	fn uri_path_extracts_from_absolute_form() {
		assert_eq!(uri_path("rtsp://host:8554/cam1"), "/cam1");
		assert_eq!(uri_path("rtsps://host/cam1/sub"), "/cam1/sub");
		assert_eq!(uri_path("rtsp://host"), "/");
	}

	#[test]
	fn uri_path_passthrough_for_path_only_form() {
		assert_eq!(uri_path("/cam1"), "/cam1");
		assert_eq!(uri_path("/cam1/sub?x=1"), "/cam1/sub?x=1");
	}

	#[test]
	fn resolves_bare_camera_to_main() {
		assert_eq!(
			resolve("/cam1"),
			Some(ResolvedPath {
				camera: "cam1".to_string(),
				stream: StreamKind::Main,
			})
		);
	}

	#[test]
	fn resolves_trailing_slash() {
		assert_eq!(
			resolve("/cam1/"),
			Some(ResolvedPath {
				camera: "cam1".to_string(),
				stream: StreamKind::Main,
			})
		);
	}

	#[test]
	fn resolves_all_stream_aliases() {
		for suffix in &["main", "mainstream", "MAIN", "MainStream"] {
			let r = resolve(&format!("/cam1/{suffix}")).unwrap();
			assert_eq!(r.stream, StreamKind::Main, "suffix {suffix}");
		}
		for suffix in &["sub", "substream", "SUB", "SubStream"] {
			let r = resolve(&format!("/cam1/{suffix}")).unwrap();
			assert_eq!(r.stream, StreamKind::Sub);
		}
		for suffix in &["extern", "externstream", "EXTERN"] {
			let r = resolve(&format!("/cam1/{suffix}")).unwrap();
			assert_eq!(r.stream, StreamKind::Extern);
		}
	}

	#[test]
	fn preserves_camera_name_case() {
		let r = resolve("/FrontDoor/sub").unwrap();
		assert_eq!(r.camera, "FrontDoor");
	}

	#[test]
	fn rejects_empty_and_root() {
		assert_eq!(resolve(""), None);
		assert_eq!(resolve("/"), None);
	}

	#[test]
	fn rejects_unknown_suffix() {
		assert_eq!(resolve("/cam1/unknown"), None);
	}

	#[test]
	fn rejects_extra_segments() {
		assert_eq!(resolve("/cam1/main/extra"), None);
	}

	#[test]
	fn stream_kind_display_matches_canonical_suffix() {
		assert_eq!(StreamKind::Main.to_string(), "main");
		assert_eq!(StreamKind::Sub.to_string(), "sub");
		assert_eq!(StreamKind::Extern.to_string(), "extern");
	}

	#[test]
	fn rejects_traversal_three_segments() {
		assert_eq!(resolve("/cam1/../etc"), None);
		assert_eq!(resolve("/../cam1/main"), None);
		assert_eq!(resolve("/cam1/main/extra"), None);
	}

	#[test]
	fn rejects_traversal_dotdot_as_stream_suffix() {
		assert_eq!(resolve("/cam1/.."), None);
		assert_eq!(resolve("/cam1/."), None);
	}

	#[test]
	fn dotdot_as_camera_name_returns_unmatched() {
		// Structurally valid; the provider then answers `UnknownCamera`.
		let r = resolve("/..").expect("structurally a 1-segment path");
		assert_eq!(r.camera, "..");
		assert_eq!(r.stream, StreamKind::Main);
	}
}
