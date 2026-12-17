use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use crate::error::NebulaError;

pub(crate) async fn run_blocking_cancellable<T, F, C>(
    cancel: &mut C,
    label: &str,
    work: F,
) -> Result<T, NebulaError>
where
    T: Send + 'static,
    F: FnOnce(&AtomicBool) -> Result<T, NebulaError> + Send + 'static,
    C: Future<Output = ()> + Unpin,
{
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let flag_clone = cancel_flag.clone();
    let mut handle = tokio::task::spawn_blocking(move || work(&flag_clone));
    tokio::select! {
        biased;
        _ = cancel => {
            cancel_flag.store(true, Ordering::Relaxed);
            let _ = handle.await;
            Err(NebulaError::Cancelled)
        }
        res = &mut handle => {
            res.map_err(|e| NebulaError::Download(format!("{label} task failed: {e}")))?
        }
    }
}
