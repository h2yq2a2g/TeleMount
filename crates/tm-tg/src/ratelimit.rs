//! Live-resizable async token-bucket bandwidth limiter (`0` KB/s = unlimited).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::time::Instant;

const MIN_BURST_BYTES: f64 = 64.0 * 1024.0;

#[derive(Debug)]
struct BucketState {
    rate_bps: f64,
    burst_bytes: f64,
    tokens: f64,
    last_refill: Instant,
}

/// Shareable async token-bucket rate limiter whose limit can be adjusted live at runtime.
#[derive(Clone, Debug)]
pub struct RateLimiter {
    inner: Arc<Mutex<BucketState>>,
}

impl Default for RateLimiter {
    fn default() -> Self {
        Self::unlimited()
    }
}

impl RateLimiter {
    /// Creates an unlimited rate limiter (`0` KB/s).
    pub fn unlimited() -> Self {
        Self::new_kbps(0)
    }

    /// Creates a rate limiter capped at `limit_kbps` kilobytes/sec (`0` = unlimited).
    pub fn new_kbps(limit_kbps: u64) -> Self {
        let rate_bps = kbps_to_bps(limit_kbps);
        let burst_bytes = burst_for_rate(rate_bps);
        Self {
            inner: Arc::new(Mutex::new(BucketState {
                rate_bps,
                burst_bytes,
                tokens: burst_bytes,
                last_refill: Instant::now(),
            })),
        }
    }

    /// Updates the rate limit live (`0` disables throttling immediately).
    pub fn set_limit_kbps(&self, limit_kbps: u64) {
        let rate_bps = kbps_to_bps(limit_kbps);
        let burst_bytes = burst_for_rate(rate_bps);
        let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        state.rate_bps = rate_bps;
        state.burst_bytes = burst_bytes;
        state.tokens = state.tokens.min(burst_bytes);
        state.last_refill = Instant::now();
    }

    /// Updates the rate limit asynchronously (guaranteed applied before return).
    pub async fn set_limit_kbps_async(&self, limit_kbps: u64) {
        self.set_limit_kbps(limit_kbps);
    }

    /// Returns the currently configured limit in KB/s (`0` = unlimited).
    pub async fn limit_kbps(&self) -> u64 {
        let state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if state.rate_bps <= 0.0 {
            0
        } else {
            (state.rate_bps / 1024.0).round() as u64
        }
    }

    /// Acquires permission to transfer `bytes`, sleeping as needed to honor the token bucket.
    ///
    /// Large transfers exceeding the burst window are acquired in bounded slices so a live
    /// rate-limit change or unlimited override takes effect promptly.
    pub async fn acquire(&self, bytes: u64) {
        let mut remaining = bytes as f64;
        while remaining > 0.0 {
            let sleep_for = {
                let mut state = self.inner.lock().unwrap_or_else(|e| e.into_inner());
                if state.rate_bps <= 0.0 {
                    return;
                }

                let now = Instant::now();
                let elapsed = now.saturating_duration_since(state.last_refill).as_secs_f64();
                state.last_refill = now;
                state.tokens = (state.tokens + elapsed * state.rate_bps).min(state.burst_bytes);

                let take = remaining.min(state.burst_bytes);
                if state.tokens >= take {
                    state.tokens -= take;
                    remaining -= take;
                    None
                } else {
                    let deficit = take - state.tokens;
                    let wait_secs = (deficit / state.rate_bps).max(0.001);
                    // Cap sleep slice to 250ms so live rate updates react immediately.
                    Some(Duration::from_secs_f64(wait_secs.min(0.25)))
                }
            };

            if let Some(d) = sleep_for {
                tokio::time::sleep(d).await;
            }
        }
    }
}

#[inline]
fn kbps_to_bps(limit_kbps: u64) -> f64 {
    if limit_kbps == 0 {
        0.0
    } else {
        (limit_kbps as f64) * 1024.0
    }
}

#[inline]
fn burst_for_rate(rate_bps: f64) -> f64 {
    if rate_bps <= 0.0 {
        0.0
    } else {
        (rate_bps * 0.25).max(MIN_BURST_BYTES)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn unlimited_limiter_does_not_block() {
        let rl = RateLimiter::unlimited();
        let start = Instant::now();
        rl.acquire(10 * 1024 * 1024).await;
        assert!(start.elapsed() < Duration::from_millis(50));
        assert_eq!(rl.limit_kbps().await, 0);
    }

    #[tokio::test]
    async fn throttles_and_resizes_live() {
        // 512 KB/s -> burst is 128 KiB. Acquiring 256 KiB total must wait ~250ms.
        let rl = RateLimiter::new_kbps(512);
        let start = Instant::now();
        rl.acquire(128 * 1024).await; // drains burst
        rl.acquire(128 * 1024).await; // waits for refill (~250ms)
        let elapsed = start.elapsed();
        assert!(
            elapsed >= Duration::from_millis(180) && elapsed <= Duration::from_millis(750),
            "expected ~250ms throttle window, got {elapsed:?}"
        );

        // Switching live to unlimited immediately unblocks subsequent transfers.
        rl.set_limit_kbps_async(0).await;
        assert_eq!(rl.limit_kbps().await, 0);
        let t2 = Instant::now();
        rl.acquire(4 * 1024 * 1024).await;
        assert!(t2.elapsed() < Duration::from_millis(50));
    }

    #[tokio::test]
    async fn set_limit_kbps_applies_synchronously_in_order() {
        let rl = RateLimiter::unlimited();
        for limit in [100, 500, 200, 0] {
            rl.set_limit_kbps(limit);
        }
        assert_eq!(rl.limit_kbps().await, 0);
    }
}
