use std::collections::{HashMap, HashSet, VecDeque};

use tokio::task::JoinHandle;

use super::events::InternalEvent;
use super::WorkerState;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum UpdatePriority {
    High,
    Low,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct QueuedUpdateCheck {
    pub(super) slug: String,
    pub(super) manual: bool,
}

#[derive(Debug, Default)]
pub(super) struct ManualUpdateBatch {
    pub(super) remaining: HashSet<String>,
    pub(super) completed_count: usize,
    pub(super) avail: usize,
    pub(super) errs: Vec<String>,
}

#[derive(Debug, Default)]
pub(super) struct UpdateScheduler {
    next_check_id: u64,
    high_queue: VecDeque<QueuedUpdateCheck>,
    low_queue: VecDeque<QueuedUpdateCheck>,
    pub(super) in_flight: HashMap<String, (u64, bool, JoinHandle<()>)>,
    in_flight_high: HashSet<String>,
}

impl UpdateScheduler {
    pub(super) fn alloc_check_id(&mut self) -> u64 {
        self.next_check_id = self.next_check_id.wrapping_add(1);
        self.next_check_id
    }

    pub(super) fn enqueue(&mut self, slug: String, priority: UpdatePriority, manual: bool) {
        if let Some((_, in_flight_manual, _)) = self.in_flight.get_mut(&slug) {
            if manual {
                *in_flight_manual = true;
            }
            return;
        }
        match priority {
            UpdatePriority::High => {
                let mut merged_manual = manual;
                if let Some(pos) = self.low_queue.iter().position(|q| q.slug == slug) {
                    if let Some(old) = self.low_queue.remove(pos) {
                        merged_manual |= old.manual;
                    }
                }
                if let Some(pos) = self.high_queue.iter().position(|q| q.slug == slug) {
                    if let Some(old) = self.high_queue.remove(pos) {
                        merged_manual |= old.manual;
                    }
                }
                self.high_queue.push_front(QueuedUpdateCheck {
                    slug,
                    manual: merged_manual,
                });
            }
            UpdatePriority::Low => {
                if let Some(existing) = self.high_queue.iter_mut().find(|q| q.slug == slug) {
                    existing.manual |= manual;
                    return;
                }
                if let Some(existing) = self.low_queue.iter_mut().find(|q| q.slug == slug) {
                    existing.manual |= manual;
                    return;
                }
                self.low_queue.push_back(QueuedUpdateCheck { slug, manual });
            }
        }
    }

    pub(super) fn pop_next_runnable(
        &mut self,
        max_parallel: usize,
    ) -> Option<(QueuedUpdateCheck, UpdatePriority)> {
        let limit = max_parallel.max(1);
        let active = self.in_flight.len();
        // High-priority manual requests go first and receive 1 express slot if all regular
        // slots are currently occupied by low-priority background checks.
        if !self.high_queue.is_empty()
            && (active < limit || (active == limit && self.in_flight_high.is_empty()))
        {
            return self
                .high_queue
                .pop_front()
                .map(|item| (item, UpdatePriority::High));
        }
        if active < limit && !self.low_queue.is_empty() {
            return self
                .low_queue
                .pop_front()
                .map(|item| (item, UpdatePriority::Low));
        }
        None
    }

    pub(super) fn mark_started(
        &mut self,
        check_id: u64,
        slug: String,
        priority: UpdatePriority,
        manual: bool,
        handle: JoinHandle<()>,
    ) {
        if priority == UpdatePriority::High {
            self.in_flight_high.insert(slug.clone());
        }
        self.in_flight.insert(slug, (check_id, manual, handle));
    }

    pub(super) fn complete(&mut self, slug: &str, check_id: u64) -> Option<bool> {
        let matches = self
            .in_flight
            .get(slug)
            .is_some_and(|(id, _, _)| *id == check_id);
        if !matches {
            return None;
        }
        self.in_flight_high.remove(slug);
        self.in_flight.remove(slug).map(|(_, manual, _)| manual)
    }

    pub(super) fn cancel_slug(&mut self, slug: &str) {
        self.high_queue.retain(|q| q.slug != slug);
        self.low_queue.retain(|q| q.slug != slug);
        self.in_flight_high.remove(slug);
        if let Some((_, _, handle)) = self.in_flight.remove(slug) {
            handle.abort();
        }
    }

    pub(super) fn abort_all(&mut self) {
        self.high_queue.clear();
        self.low_queue.clear();
        self.in_flight_high.clear();
        for (_, (_, _, handle)) in self.in_flight.drain() {
            handle.abort();
        }
    }

    pub(super) fn is_busy(&self) -> bool {
        !self.in_flight.is_empty() || !self.high_queue.is_empty() || !self.low_queue.is_empty()
    }

    pub(super) fn has_manual_pending(&self) -> bool {
        self.in_flight.values().any(|(_, m, _)| *m)
            || self.high_queue.iter().any(|q| q.manual)
            || self.low_queue.iter().any(|q| q.manual)
    }
}

impl WorkerState {
    pub(super) fn finish_manual_batch_if_complete(&mut self) {
        let done = self
            .manual_update_batch
            .as_ref()
            .is_some_and(|b| b.remaining.is_empty());
        if !done {
            return;
        }
        let finished = self.manual_update_batch.take().unwrap();
        if finished.completed_count == 0 {
            return;
        }
        if !finished.errs.is_empty() {
            self.banner_err(format!("Update check error: {}", finished.errs.join("; ")));
        } else if finished.avail > 0 {
            self.banner_ok(format!("{} game update(s) available.", finished.avail));
        } else {
            self.banner_ok("All checked games are up to date.");
        }
    }

    pub(super) fn enqueue_auto_update_checks(&mut self) {
        let slugs: Vec<String> = self
            .config
            .games
            .iter()
            .filter(|(s, g)| g.gog_id.is_some() && !self.is_job_on_game(s, g.gog_id.as_deref()))
            .map(|(s, _)| s.clone())
            .collect();
        if slugs.is_empty() {
            return;
        }
        for slug in slugs {
            self.update_scheduler
                .enqueue(slug, UpdatePriority::Low, false);
        }
        self.drain_update_queue();
        self.push_snapshot_and_maybe_cover();
    }

    pub(super) fn drain_update_queue(&mut self) {
        let max_parallel = self.config.updates.effective_max_parallel_checks();
        while let Some((item, priority)) = self.update_scheduler.pop_next_runnable(max_parallel) {
            // Skip games removed since queueing, or with a job running on them.
            let game = match self.config.games.get(&item.slug) {
                Some(g) if !self.is_job_on_game(&item.slug, g.gog_id.as_deref()) => g.clone(),
                _ => {
                    if let Some(ref mut batch) = self.manual_update_batch {
                        batch.remaining.remove(&item.slug);
                    }
                    self.finish_manual_batch_if_complete();
                    continue;
                }
            };
            let check_id = self.update_scheduler.alloc_check_id();
            let lib_client = self.library_client.clone();
            let auth_client = self.auth_client.clone();
            let auth_path = self.auth_path();
            let ev_tx = self.ev_tx.clone();
            let slug = item.slug.clone();
            let handle = tokio::spawn(async move {
                let result = lib_client
                    .check_update_with_token_provider(&game, || async move {
                        auth_client
                            .ensure_fresh_tokens(&auth_path)
                            .await
                            .ok()
                            .map(|t| t.access_token)
                    })
                    .await
                    .map_err(|e| e.to_string());
                let _ = ev_tx.send(InternalEvent::UpdateCheckFinished {
                    check_id,
                    slug,
                    result,
                });
            });
            self.update_scheduler
                .mark_started(check_id, item.slug, priority, item.manual, handle);
        }
    }

    pub(super) fn cancel_update_checks_for_active_job(&mut self) {
        let matching_slugs: Vec<String> = self
            .config
            .games
            .iter()
            .filter(|(s, g)| self.is_job_on_game(s, g.gog_id.as_deref()))
            .map(|(s, _)| s.clone())
            .collect();
        if matching_slugs.is_empty() {
            return;
        }
        for slug in matching_slugs {
            self.update_scheduler.cancel_slug(&slug);
            if let Some(ref mut batch) = self.manual_update_batch {
                batch.remaining.remove(&slug);
            }
        }
        self.finish_manual_batch_if_complete();
        self.drain_update_queue();
    }

    pub(super) fn invalidate_update_state_for_slug(&mut self, slug: &str) {
        self.update_scheduler.cancel_slug(slug);
        self.updates.remove(slug);
        if let Some(ref mut batch) = self.manual_update_batch {
            batch.remaining.remove(slug);
        }
        self.finish_manual_batch_if_complete();
        self.drain_update_queue();
    }
}
