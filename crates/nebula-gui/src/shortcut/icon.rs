//! Finds a picture for a game, and makes it an icon.

use std::fs::File;
use std::io::{self, Cursor, Read};
use std::path::Path;

use image::{DynamicImage, ImageFormat, RgbaImage};

use crate::covers::{decode_image, DecodedCover, MAX_COVER_BYTES};

/// From the files of the game.
pub fn from_game(install_dir: &Path, gog_id: Option<&str>) -> Option<DynamicImage> {
    // GOG's installers put them there, for Windows and for Linux games.
    let ico = gog_id.map(|id| install_dir.join(format!("goggame-{id}.ico")));
    let png = [Some(install_dir), install_dir.parent()];
    let png = png.map(|dir| Some(dir?.join("support/icon.png")));
    ico.into_iter()
        .chain(png.into_iter().flatten())
        .find_map(|path| read(&path))
}

fn read(path: &Path) -> Option<DynamicImage> {
    let mut bytes = Vec::new();
    let limit = MAX_COVER_BYTES as u64 + 1;
    File::open(path)
        .ok()?
        .take(limit)
        .read_to_end(&mut bytes)
        .ok()?;
    if bytes.len() > MAX_COVER_BYTES {
        return None;
    }
    decode_image(&bytes)
}

/// Its middle, because icons are square.
pub fn from_cover(cover: DecodedCover) -> Option<DynamicImage> {
    let (width, height) = (cover.width, cover.height);
    let side = width.min(height);
    let pixels = RgbaImage::from_raw(width, height, cover.rgba)?;
    let (x, y) = ((width - side) / 2, (height - side) / 2);
    Some(DynamicImage::from(pixels).crop_imm(x, y, side, side))
}

pub fn as_png(icon: &DynamicImage) -> io::Result<Vec<u8>> {
    let mut png = Cursor::new(Vec::new());
    let encoded = icon.write_to(&mut png, ImageFormat::Png);
    encoded.map_err(io::Error::other)?;
    Ok(png.into_inner())
}

#[cfg(test)]
mod tests {
    use std::fs;

    use image::codecs::ico::{IcoEncoder, IcoFrame};
    use image::{ExtendedColorType, GenericImageView, Rgba, RgbaImage};

    use super::*;
    use crate::worker::tests::temp_dir;

    fn ico(sizes: &[u32]) -> Vec<u8> {
        let frame = |size: &u32| {
            let pixels = RgbaImage::new(*size, *size).into_raw();
            IcoFrame::as_png(&pixels, *size, *size, ExtendedColorType::Rgba8).unwrap()
        };
        let frames: Vec<_> = sizes.iter().map(frame).collect();
        let mut file = Vec::new();
        IcoEncoder::new(&mut file).encode_images(&frames).unwrap();
        file
    }

    #[test]
    fn test_icon_from_the_files_of_the_game() {
        let parent = temp_dir("shortcut_icon");
        let dir = parent.join("game");
        fs::create_dir_all(dir.join("support")).unwrap();
        fs::create_dir(parent.join("support")).unwrap();
        let size = |id| from_game(&dir, id).map(|icon| icon.width());
        assert_eq!(size(Some("42")), None);

        let save = |path: &Path, size| RgbaImage::new(size, size).save(path).unwrap();
        save(&parent.join("support/icon.png"), 48);
        assert_eq!(size(Some("42")), Some(48));
        save(&dir.join("support/icon.png"), 64);
        assert_eq!(size(Some("42")), Some(64));
        let ico_file = dir.join("goggame-42.ico");
        fs::write(&ico_file, "damaged").unwrap();
        assert_eq!(size(Some("42")), Some(64));
        fs::write(&ico_file, ico(&[16, 256, 32])).unwrap();
        assert_eq!(size(Some("42")), Some(256));
        assert_eq!(size(Some("7")), Some(64));
        assert_eq!(size(None), Some(64));

        // Too large to be an icon.
        fs::write(&ico_file, [ico(&[16]), vec![0; 3 << 20]].concat()).unwrap();
        assert_eq!(size(Some("42")), Some(64));
        let _ = fs::remove_dir_all(&parent);
    }

    #[test]
    fn test_icon_is_the_middle_of_the_cover() {
        for (width, height, x, y) in [(600, 800, 0, 100), (800, 600, 100, 0)] {
            let pixel = |x, y| Rgba([(x / 4) as u8, (y / 4) as u8, 0, 255]);
            let cover = DecodedCover {
                width,
                height,
                rgba: RgbaImage::from_fn(width, height, pixel).into_raw(),
            };
            let icon = from_cover(cover).unwrap();
            assert_eq!(icon.dimensions(), (600, 600));
            assert_eq!(icon.get_pixel(0, 0), pixel(x, y));
            assert_eq!(icon.get_pixel(599, 599), pixel(x + 599, y + 599));
        }
        let cut_off = DecodedCover {
            width: 600,
            height: 800,
            rgba: vec![0; 4],
        };
        assert!(from_cover(cut_off).is_none());
    }
}
