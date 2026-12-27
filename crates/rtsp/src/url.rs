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
	fn uri_path_table() {
		for (uri, path) in [
			("rtsp://host:8554/cam1", "/cam1"),
			("rtsps://host/cam1/sub", "/cam1/sub"),
			("rtsp://host", "/"),
			("/cam1", "/cam1"),
			("/cam1/sub?x=1", "/cam1/sub?x=1"),
		] {
			assert_eq!(uri_path(uri), path, "{uri}");
		}
	}

	#[test]
	fn resolves_supported_paths() {
		use StreamKind::{Extern, Main, Sub};
		for (path, camera, stream) in [
			("/cam1", "cam1", Main),
			("/cam1/", "cam1", Main),
			("/cam1/main", "cam1", Main),
			("/cam1/mainstream", "cam1", Main),
			("/cam1/MainStream", "cam1", Main),
			("/cam1/sub", "cam1", Sub),
			("/cam1/substream", "cam1", Sub),
			("/FrontDoor/SUB", "FrontDoor", Sub),
			("/cam1/extern", "cam1", Extern),
			("/cam1/externstream", "cam1", Extern),
			("/cam1/EXTERN", "cam1", Extern),
		] {
			let expected = ResolvedPath {
				camera: camera.to_string(),
				stream,
			};
			assert_eq!(resolve(path), Some(expected), "{path}");
		}
		for stream in [Main, Sub, Extern] {
			let resolved = resolve(&format!("/cam1/{stream}")).unwrap();
			assert_eq!(resolved.stream, stream);
		}
	}

	#[test]
	fn rejects_other_paths() {
		for path in [
			"",
			"/",
			"/cam1/unknown",
			"/cam1/..",
			"/cam1/.",
			"/cam1/main/extra",
			"/cam1/../etc",
			"/../cam1/main",
		] {
			assert_eq!(resolve(path), None, "{path:?}");
		}
	}
}
