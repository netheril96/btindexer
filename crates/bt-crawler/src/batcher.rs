//! Fixed-deadline channel batching helpers for sink and triage pipeline stages.

use std::num::NonZeroUsize;
use std::time::Duration;

use tokio::sync::{mpsc, watch};

/// Collects up to `max_batch` items from `rx`, waiting at most `max_wait` after the
/// first item arrives.
///
/// Returns `None` only when `rx` is closed and empty. If `rx` closes after yielding at
/// least one item, the partial batch is returned immediately and subsequent calls return
/// `None`. When `max_batch == 1`, the first item is returned immediately without arming a
/// timer.
pub async fn next_batch<T>(
    rx: &mut mpsc::Receiver<T>,
    max_batch: NonZeroUsize,
    max_wait: Duration,
) -> Option<Vec<T>> {
    let first = rx.recv().await?;
    let limit = max_batch.get();
    let mut batch = Vec::with_capacity(limit.min(1024));
    batch.push(first);
    if limit == 1 {
        return Some(batch);
    }

    let sleep = tokio::time::sleep(max_wait);
    tokio::pin!(sleep);

    while batch.len() < limit {
        tokio::select! {
            biased;
            maybe_item = rx.recv() => {
                match maybe_item {
                    Some(item) => batch.push(item),
                    None => break,
                }
            }
            () = &mut sleep => break,
        }
    }

    Some(batch)
}

/// Collects up to `max_batch` items from `rx` while `shutdown` remains `false`, waiting
/// at most `max_wait` after the first item arrives.
///
/// Returns `None` immediately if `shutdown` is already `true`, if `shutdown` fires before
/// an item arrives or mid-`max_wait` (dropping un-triaged buffered items cleanly), or if
/// `rx` is closed and empty.
pub async fn next_batch_until_shutdown<T>(
    rx: &mut mpsc::Receiver<T>,
    max_batch: NonZeroUsize,
    max_wait: Duration,
    shutdown: &mut watch::Receiver<bool>,
) -> Option<Vec<T>> {
    if *shutdown.borrow() {
        return None;
    }

    let first = tokio::select! {
        biased;
        _ = shutdown.wait_for(|&s| s) => return None,
        maybe_item = rx.recv() => maybe_item?,
    };

    let limit = max_batch.get();
    let mut batch = Vec::with_capacity(limit.min(1024));
    batch.push(first);
    if limit == 1 {
        return Some(batch);
    }

    let sleep = tokio::time::sleep(max_wait);
    tokio::pin!(sleep);

    while batch.len() < limit {
        tokio::select! {
            biased;
            _ = shutdown.wait_for(|&s| s) => return None,
            maybe_item = rx.recv() => {
                match maybe_item {
                    Some(item) => batch.push(item),
                    None => break,
                }
            }
            () = &mut sleep => break,
        }
    }

    Some(batch)
}

#[cfg(test)]
mod tests {
    use tokio::time::Instant;

    use super::*;

    fn nz(n: usize) -> NonZeroUsize {
        NonZeroUsize::new(n).expect("test batch size must be non-zero")
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_max_one_returns_immediately_without_timer() {
        let (tx, mut rx) = mpsc::channel(8);
        tx.send(10).await.unwrap();
        tx.send(20).await.unwrap();

        let start = Instant::now();
        assert_eq!(
            next_batch(&mut rx, nz(1), Duration::from_secs(60)).await,
            Some(vec![10])
        );
        assert_eq!(start.elapsed(), Duration::ZERO);

        assert_eq!(
            next_batch(&mut rx, nz(1), Duration::from_secs(60)).await,
            Some(vec![20])
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_full_batch_returns_immediately() {
        let (tx, mut rx) = mpsc::channel(8);
        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        tx.send(3).await.unwrap();

        let start = Instant::now();
        let batch = next_batch(&mut rx, nz(3), Duration::from_secs(30)).await;
        assert_eq!(batch, Some(vec![1, 2, 3]));
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_trickle_flushes_at_exact_max_wait_without_resetting_deadline() {
        let (tx, mut rx) = mpsc::channel(8);
        let max_wait = Duration::from_secs(10);

        let handle = tokio::spawn(async move { next_batch(&mut rx, nz(5), max_wait).await });

        tx.send(1).await.unwrap();
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        tokio::time::advance(Duration::from_secs(4)).await;
        tx.send(2).await.unwrap();
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        tokio::time::advance(Duration::from_secs(5)).await;
        tx.send(3).await.unwrap();
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        // 9.999s total elapsed: still waiting for the original 10s deadline.
        tokio::time::advance(Duration::from_millis(999)).await;
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        // Exact 10.000s total elapsed: flushes partial batch immediately.
        tokio::time::advance(Duration::from_millis(1)).await;
        let batch = handle.await.unwrap();
        assert_eq!(batch, Some(vec![1, 2, 3]));
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_closed_channel_flushes_partial_then_returns_none() {
        let (tx, mut rx) = mpsc::channel(8);
        tx.send(7).await.unwrap();
        tx.send(8).await.unwrap();
        drop(tx);

        let start = Instant::now();
        assert_eq!(
            next_batch(&mut rx, nz(5), Duration::from_secs(60)).await,
            Some(vec![7, 8])
        );
        assert_eq!(start.elapsed(), Duration::ZERO);

        assert_eq!(
            next_batch(&mut rx, nz(5), Duration::from_secs(60)).await,
            None
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_closed_empty_channel_returns_none() {
        let (tx, mut rx) = mpsc::channel::<u32>(4);
        drop(tx);

        let start = Instant::now();
        assert_eq!(
            next_batch(&mut rx, nz(4), Duration::from_secs(10)).await,
            None
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_until_shutdown_exits_immediately_when_already_true() {
        let (tx, mut rx) = mpsc::channel(4);
        tx.send(1).await.unwrap();
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(true);

        let start = Instant::now();
        assert_eq!(
            next_batch_until_shutdown(&mut rx, nz(4), Duration::from_secs(10), &mut shutdown_rx)
                .await,
            None
        );
        assert_eq!(start.elapsed(), Duration::ZERO);
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_until_shutdown_exits_cleanly_mid_max_wait() {
        let (tx, mut rx) = mpsc::channel(8);
        let (shutdown_tx, mut shutdown_rx) = watch::channel(false);

        let start = Instant::now();
        let handle = tokio::spawn(async move {
            next_batch_until_shutdown(&mut rx, nz(5), Duration::from_secs(30), &mut shutdown_rx)
                .await
        });

        tx.send(42).await.unwrap();
        tokio::time::advance(Duration::from_secs(3)).await;
        tokio::task::yield_now().await;
        assert!(!handle.is_finished());

        shutdown_tx.send(true).unwrap();
        let res = handle.await.unwrap();
        assert_eq!(res, None);
        assert_eq!(start.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn next_batch_until_shutdown_flushes_full_and_timeout_when_false() {
        let (tx, mut rx) = mpsc::channel(8);
        let (_shutdown_tx, mut shutdown_rx) = watch::channel(false);

        tx.send(1).await.unwrap();
        tx.send(2).await.unwrap();
        assert_eq!(
            next_batch_until_shutdown(&mut rx, nz(2), Duration::from_secs(10), &mut shutdown_rx)
                .await,
            Some(vec![1, 2])
        );

        tx.send(3).await.unwrap();
        let batch =
            next_batch_until_shutdown(&mut rx, nz(4), Duration::from_secs(5), &mut shutdown_rx)
                .await;
        assert_eq!(batch, Some(vec![3]));
    }
}
