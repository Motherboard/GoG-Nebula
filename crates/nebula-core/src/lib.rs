pub mod auth;
pub mod comm;
pub mod config;
pub mod downloader;
pub mod error;
pub mod fs_util;
pub mod http;
pub mod launcher;
pub mod library;
pub mod manifest;

pub mod proto {
    pub mod pb {
        include!(concat!(env!("OUT_DIR"), "/gog.protocols.pb.rs"));
    }

    pub mod comm_service {
        include!(concat!(
            env!("OUT_DIR"),
            "/galaxy.protocols.communication_service.rs"
        ));
    }

    pub mod webbroker {
        include!(concat!(
            env!("OUT_DIR"),
            "/galaxy.protocols.webbroker_service.rs"
        ));
    }
}

pub fn encode_galaxy_user_id(raw_user_id: u64) -> u64 {
    (2u64 << 56) | (raw_user_id & 0x00FF_FFFF_FFFF_FFFF)
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    static COUNTER: AtomicU64 = AtomicU64::new(0);

    pub(crate) fn unique_test_dir(prefix: &str) -> PathBuf {
        let id = COUNTER.fetch_add(1, Ordering::Relaxed);
        let dir = std::env::temp_dir().join(format!(
            "gog_nebula_test_{prefix}_{}_{id}",
            std::process::id()
        ));
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_encode_galaxy_user_id_sets_user_type_high_byte() {
        assert_eq!(
            encode_galaxy_user_id(46988776515139971),
            (2u64 << 56) | 46988776515139971
        );
        assert_eq!(encode_galaxy_user_id(12345), 0x0200_0000_0000_3039);
    }
}
