use std::time::Duration;

pub(super) const ADAPTIVE_WINDOW_SECS: u64 = 3;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ScaleAction {
    Initial,
    ScaledUp,
    ScaledDown,
    Held,
}

#[derive(Debug, Clone)]
pub struct AdaptiveConcurrency {
    min: usize,
    max: usize,
    current: usize,
    best_bps: f64,
    prev_bps: Option<f64>,
    last_action: ScaleAction,
    cooldown_windows: u8,
    held_windows: u8,
}

impl AdaptiveConcurrency {
    pub fn new(min: usize, initial: usize, max: usize) -> Self {
        let min = min.max(1);
        let max = max.max(min);
        let current = initial.clamp(min, max);
        Self {
            min,
            max,
            current,
            best_bps: 0.0,
            prev_bps: None,
            last_action: ScaleAction::Initial,
            cooldown_windows: 0,
            held_windows: 0,
        }
    }

    pub fn current(&self) -> usize {
        self.current
    }

    pub fn record_window(
        &mut self,
        bytes: u64,
        elapsed: Duration,
        transient_errors: usize,
    ) -> usize {
        if transient_errors > 0 {
            self.current = (self.current / 2).max(self.min);
            self.cooldown_windows = 1;
            self.held_windows = 0;
            self.prev_bps = None;
            self.last_action = ScaleAction::ScaledDown;
            return self.current;
        }

        let secs = elapsed.as_secs_f64();
        if secs <= 0.0 || bytes == 0 {
            return self.current;
        }
        let bps = bytes as f64 / secs;

        if self.cooldown_windows > 0 {
            self.cooldown_windows -= 1;
            self.prev_bps = Some(bps);
            self.best_bps = self.best_bps.max(bps);
            self.last_action = ScaleAction::Held;
            return self.current;
        }

        let step = if self.current < 8 { 2 } else { 1 };
        match self.prev_bps {
            None => {
                self.prev_bps = Some(bps);
                self.best_bps = self.best_bps.max(bps);
                if self.current < self.max {
                    self.current = (self.current + step).min(self.max);
                    self.last_action = ScaleAction::ScaledUp;
                } else {
                    self.last_action = ScaleAction::Held;
                }
            }
            Some(prev) => {
                if self.last_action == ScaleAction::ScaledUp {
                    if bps >= prev * 1.10 {
                        self.prev_bps = Some(bps);
                        self.best_bps = self.best_bps.max(bps);
                        if self.current < self.max {
                            self.current = (self.current + step).min(self.max);
                            self.last_action = ScaleAction::ScaledUp;
                        } else {
                            self.last_action = ScaleAction::Held;
                        }
                    } else if bps < prev * 0.90 {
                        self.current = self.current.saturating_sub(1).max(self.min);
                        self.cooldown_windows = 1;
                        self.held_windows = 0;
                        self.prev_bps = Some(bps);
                        self.last_action = ScaleAction::ScaledDown;
                    } else {
                        self.prev_bps = Some(bps);
                        self.best_bps = self.best_bps.max(bps);
                        self.held_windows = 1;
                        self.last_action = ScaleAction::Held;
                    }
                } else {
                    self.prev_bps = Some(bps);
                    self.best_bps = self.best_bps.max(bps);
                    self.held_windows = self.held_windows.saturating_add(1);
                    // Periodically re-probe +1 after 3 quiet windows in case bandwidth freed up
                    if self.held_windows >= 3 && self.current < self.max {
                        self.current = (self.current + 1).min(self.max);
                        self.held_windows = 0;
                        self.last_action = ScaleAction::ScaledUp;
                    } else {
                        self.last_action = ScaleAction::Held;
                    }
                }
            }
        }

        self.current
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_adaptive_concurrency_scales_up_plateaus_and_backs_off_on_errors_or_regression() {
        let mut ctrl = AdaptiveConcurrency::new(2, 4, 16);
        assert_eq!(ctrl.current(), 4);

        // First clean window (10 MB/s) probes up (+2 -> 6)
        assert_eq!(ctrl.record_window(30_000_000, Duration::from_secs(3), 0), 6);
        // Throughput improved +40% (14 MB/s) -> scales up again (+2 -> 8)
        assert_eq!(ctrl.record_window(42_000_000, Duration::from_secs(3), 0), 8);
        // Plateau (+2%, 14.3 MB/s) -> holds at 8
        assert_eq!(ctrl.record_window(42_900_000, Duration::from_secs(3), 0), 8);
        // Transient congestion (429 / 5xx) -> halves immediately to 4
        assert_eq!(ctrl.record_window(20_000_000, Duration::from_secs(3), 1), 4);
        // Cooldown holds steady before probing again
        assert_eq!(ctrl.record_window(30_000_000, Duration::from_secs(3), 0), 4);

        // Regression after scale-up steps back down by 1
        let mut reg = AdaptiveConcurrency::new(2, 4, 16);
        assert_eq!(reg.record_window(60_000_000, Duration::from_secs(3), 0), 6);
        // Throughput dropped 25% after scaling up -> step back to 5
        assert_eq!(reg.record_window(45_000_000, Duration::from_secs(3), 0), 5);
    }
}
