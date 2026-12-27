//! Draws the camera state onto the MQTT preview JPEG. A frame that is too large or cannot be decoded
//! or encoded passes unchanged.

use std::io::Cursor;
use std::sync::OnceLock;

use ab_glyph::{Font, FontRef, PxScale, ScaleFont};
use bytes::Bytes;
use image::{DynamicImage, GenericImageView, ImageFormat, ImageReader, Limits, Rgba};

use crate::preview_state::PreviewState;

// DejaVu Sans 2.37 with its license, cut by pyftsubset --unicodes=U+0020-007E --no-hinting --name-IDs='*'
// sha256: ebe4845e24fe6c336bebbaa88e9cb21941598010d28d4e91974ffd959bd9cbca
const FONT_BYTES: &[u8] = include_bytes!("assets/DejaVuSans.ttf");

static FONT: OnceLock<FontRef<'static>> = OnceLock::new();

fn font() -> &'static FontRef<'static> {
	FONT.get_or_init(|| FontRef::try_from_slice(FONT_BYTES).expect("embedded DejaVuSans TTF valid"))
}

/// Larger than any Reolink sensor.
const MAX_SIDE: u32 = 8192;

/// 44 megapixels in RGB; the RGBA copy for the caption comes on top.
const MAX_DECODED_BYTES: u64 = 128 * 1024 * 1024;

pub fn render(jpeg: &Bytes, state: PreviewState) -> Bytes {
	let Some(caption) = state.caption() else {
		return jpeg.clone();
	};
	let mut limits = Limits::default();
	limits.max_image_width = Some(MAX_SIDE);
	limits.max_image_height = Some(MAX_SIDE);
	limits.max_alloc = Some(MAX_DECODED_BYTES);
	let mut reader = ImageReader::with_format(Cursor::new(jpeg), ImageFormat::Jpeg);
	reader.limits(limits);
	let img = match reader.decode() {
		Ok(i) => i,
		Err(_) => return jpeg.clone(),
	};
	let overlaid = draw_caption(img, caption);
	let mut out = Vec::with_capacity(jpeg.len() + 512);
	if overlaid
		.write_to(&mut Cursor::new(&mut out), ImageFormat::Jpeg)
		.is_err()
	{
		return jpeg.clone();
	}
	Bytes::from(out)
}

/// Of the image height; readable on a 640x360 sub stream.
const TEXT_HEIGHT_FRAC: f32 = 0.10;

/// Pixels, as on a 4K picture: the time for the outline grows with the fourth power of the height.
const MAX_TEXT_HEIGHT: f32 = 216.0;

/// Of the text height.
const OUTLINE_FRAC: f32 = 0.06;

/// Of the image height.
const BOTTOM_PADDING_FRAC: f32 = 0.02;

/// Of the image height, not the width: the same distance as at the bottom.
const LEFT_PADDING_FRAC: f32 = 0.02;

fn draw_caption(img: DynamicImage, caption: &str) -> DynamicImage {
	let (w, h) = img.dimensions();
	let mut rgba = img.to_rgba8();
	let font = font();
	let h_f = h as f32;
	let scale = PxScale::from((h_f * TEXT_HEIGHT_FRAC).min(MAX_TEXT_HEIGHT));
	let scaled = font.as_scaled(scale);
	let descent = scaled.descent(); // typically negative
	let outline_r = (scale.y * OUTLINE_FRAC).round().max(2.0) as i32;
	let baseline_y = h_f - h_f * BOTTOM_PADDING_FRAC - descent.abs() - outline_r as f32;
	let mut cursor_x = h_f * LEFT_PADDING_FRAC + outline_r as f32;

	for ch in caption.chars() {
		let glyph_id = font.glyph_id(ch);
		let h_advance = scaled.h_advance(glyph_id);
		let glyph = glyph_id.with_scale_and_position(scale, ab_glyph::point(cursor_x, baseline_y));
		if let Some(outlined) = font.outline_glyph(glyph) {
			let bounds = outlined.px_bounds();
			// `draw` hands out each pixel once, but outline and fill both need it.
			let bx = bounds.min.x as i32;
			let by = bounds.min.y as i32;
			let bw = (bounds.max.x - bounds.min.x).ceil() as usize;
			let bh = (bounds.max.y - bounds.min.y).ceil() as usize;
			if bw == 0 || bh == 0 {
				cursor_x += h_advance;
				continue;
			}
			let mut cov = vec![0.0f32; bw * bh];
			outlined.draw(|gx, gy, v| {
				let gxi = gx as usize;
				let gyi = gy as usize;
				if gxi < bw && gyi < bh {
					cov[gyi * bw + gxi] = v.clamp(0.0, 1.0);
				}
			});

			// Outline: black wherever the glyph is within `outline_r`, which gives round corners.
			let r2 = outline_r * outline_r;
			for oy in -outline_r..(bh as i32 + outline_r) {
				for ox in -outline_r..(bw as i32 + outline_r) {
					let px_x = bx + ox;
					let px_y = by + oy;
					if px_x < 0 || px_y < 0 || (px_x as u32) >= w || (px_y as u32) >= h {
						continue;
					}
					let mut max_cov = 0.0f32;
					'disc: for dy in -outline_r..=outline_r {
						let sy = oy + dy;
						if sy < 0 || sy as usize >= bh {
							continue;
						}
						for dx in -outline_r..=outline_r {
							if dx * dx + dy * dy > r2 {
								continue;
							}
							let sx = ox + dx;
							if sx < 0 || sx as usize >= bw {
								continue;
							}
							let v = cov[sy as usize * bw + sx as usize];
							if v > max_cov {
								max_cov = v;
								if max_cov >= 1.0 {
									break 'disc;
								}
							}
						}
					}
					if max_cov > 0.05 {
						let px_ref = rgba.get_pixel_mut(px_x as u32, px_y as u32);
						*px_ref = blend(*px_ref, Rgba([0, 0, 0, (max_cov * 255.0) as u8]));
					}
				}
			}

			// Fill: white on top of the outline.
			for gy in 0..bh {
				for gx in 0..bw {
					let v = cov[gy * bw + gx];
					if v <= 0.0 {
						continue;
					}
					let px_x = bx + gx as i32;
					let px_y = by + gy as i32;
					if px_x < 0 || px_y < 0 || (px_x as u32) >= w || (px_y as u32) >= h {
						continue;
					}
					let px_ref = rgba.get_pixel_mut(px_x as u32, px_y as u32);
					*px_ref = blend(*px_ref, Rgba([255, 255, 255, (v * 255.0) as u8]));
				}
			}
		}
		cursor_x += h_advance;
	}
	DynamicImage::ImageRgba8(rgba)
}

/// Alpha-composite `fg` over `bg`, assuming `bg` is already opaque.
fn blend(bg: Rgba<u8>, fg: Rgba<u8>) -> Rgba<u8> {
	let a = fg[3] as u16;
	let inv = 255 - a;
	Rgba([
		((bg[0] as u16 * inv + fg[0] as u16 * a) / 255) as u8,
		((bg[1] as u16 * inv + fg[1] as u16 * a) / 255) as u8,
		((bg[2] as u16 * inv + fg[2] as u16 * a) / 255) as u8,
		255,
	])
}

#[cfg(test)]
mod tests {
	use super::*;
	use crate::test_values::fake_jpeg;

	#[test]
	fn render_live_is_passthrough() {
		let src = fake_jpeg(64, 64);
		let out = render(&src, PreviewState::Live);
		assert_eq!(out, src);
	}

	#[test]
	fn render_nonlive_changes_bytes() {
		let src = fake_jpeg(64, 64);
		let out = render(&src, PreviewState::Connecting);
		assert_ne!(out, src);
	}

	#[test]
	fn render_returns_an_invalid_or_oversized_jpeg_unchanged() {
		let bogus = Bytes::from_static(b"not a jpeg");
		assert_eq!(render(&bogus, PreviewState::Sleeping), bogus);
		// Wide enough that the caption would show.
		for (width, height) in [(8193, 16), (240, 8193)] {
			let src = fake_jpeg(width, height);
			let unchanged = render(&src, PreviewState::Sleeping) == src;
			assert!(unchanged, "{width} x {height}");
		}
	}

	#[test]
	fn the_font_has_every_letter_of_the_captions() {
		for state in [PreviewState::Connecting, PreviewState::Sleeping] {
			for letter in state.caption().unwrap().chars() {
				assert_ne!(font().glyph_id(letter).0, 0, "{letter}");
			}
		}
	}

	#[test]
	fn the_caption_is_no_taller_than_on_a_4k_picture() {
		let out = render(&fake_jpeg(200, 4320), PreviewState::Connecting);
		let img = image::load_from_memory(&out).unwrap().to_luma8();
		let is_dark = |p: &image::Luma<u8>| p[0] < 40;
		let rows = img.rows().filter(|row| row.clone().any(is_dark)).count();
		assert!((150..=242).contains(&rows), "outline over {rows} rows");
	}

	#[test]
	fn overlay_renders_on_tiny_image_without_panic() {
		// A 16 x 16 image is smaller than the caption's typical glyph
		// bounding box at 10 % text-height → exercises the "pixel out of
		// bounds, skip" branches in both the outline and fill passes.
		let src = fake_jpeg(16, 16);
		let rendered = render(&src, PreviewState::Connecting);
		assert!(rendered.starts_with(&[0xFF, 0xD8, 0xFF]));
	}
}
