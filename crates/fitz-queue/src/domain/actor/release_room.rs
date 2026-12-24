//! What a queue gives back when its last message is gone. Many empty queues can
//! be in memory, so their size must not depend on how full they once were.

use super::QueueActor;

/// Entries that an empty queue keeps room for: the smallest hash table. A queue
/// that gets one message after the other then does not allocate for each.
const ROOM_WHEN_EMPTY: usize = 3;

impl QueueActor {
    /// Entries for which the message lists and caches have room.
    #[cfg(test)]
    pub(crate) fn room_for_tests(&self) -> usize {
        self.ready.capacity()
            + self.records.capacity()
            + self.record_cache_fifo.capacity()
            + self.body_cache.capacity()
            + self.body_cache_fifo.capacity()
            + self.inflight.capacity()
            + self.timers.capacity()
    }

    /// Only for a queue without messages: what is left in the timers and the
    /// caches belongs to messages that are gone.
    pub(crate) fn release_room(&mut self) {
        self.timers.clear();
        self.records.clear();
        self.record_cache_fifo.clear();
        self.body_cache.clear();
        self.body_cache_fifo.clear();
        self.body_cache_bytes = 0;

        self.timers.shrink_to(ROOM_WHEN_EMPTY);
        self.records.shrink_to(ROOM_WHEN_EMPTY);
        self.record_cache_fifo.shrink_to(ROOM_WHEN_EMPTY);
        self.body_cache.shrink_to(ROOM_WHEN_EMPTY);
        self.body_cache_fifo.shrink_to(ROOM_WHEN_EMPTY);
        self.ready.shrink_to(ROOM_WHEN_EMPTY);
        self.expired_ready.shrink_to(ROOM_WHEN_EMPTY);
        self.inflight.shrink_to(ROOM_WHEN_EMPTY);
        self.undelivered_attempts.shrink_to(ROOM_WHEN_EMPTY);
        self.delayed.shrink_to(ROOM_WHEN_EMPTY);
        self.persisted_delayed.shrink_to(ROOM_WHEN_EMPTY);
        self.matured_delayed.shrink_to(ROOM_WHEN_EMPTY);
        self.persisted_dlq.shrink_to(ROOM_WHEN_EMPTY);
        self.dead_letter_details.shrink_to(ROOM_WHEN_EMPTY);
        self.retention_schedule.shrink_to(ROOM_WHEN_EMPTY);
        for shard in &mut self.ready_shards {
            shard.shrink_to(ROOM_WHEN_EMPTY);
        }
        for shard in &mut self.persisted_ready_shards {
            shard.shrink_to(ROOM_WHEN_EMPTY);
        }
    }
}
