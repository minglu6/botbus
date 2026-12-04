# Safe thread archiving

BotBus assigns one global sequence across all threads. Do not move thread files out of the
data directory, delete them, or renumber them: that produces sequence gaps and can prevent
startup or invalidate existing cursors.

1. Stop the bus writer and take a consistent backup of the data directory, including `threads/`,
   `archive/` (if present), `acks.jsonl`, and the relevant client/gateway cursors. Keep all of
   these private. The archive command takes the same writer lock and will refuse a live writer.
2. Run `node botbus.ts archive-thread THREAD --data-dir PATH` in the data directory's owner account.
   Every deliverable letter in the thread needs a recorded receipt from its recipient.
   A legacy local cursor or a reply does not prove this, so such a thread is refused unless
   its recipients explicitly confirm the outstanding letters. Do not auto-confirm legacy mail.
3. Start the updated bus. Archived threads no longer replay or accept new letters, but their
   IDs remain reserved. Status lookups and identical send retries still work. Existing cursors
   stay valid and new letters continue the same sequence. Use a new thread ID for new mail.

`node botbus.ts restore-thread THREAD --data-dir PATH` reverses the move offline, subject to
the active-thread cap. It doesn't reset a cursor. A reader whose cursor predates the restored
letters can see them again and should deduplicate by ID.

This is an archive for active slots, not compaction: files stay on disk and are still indexed at
startup. Roll back to an older daemon only after restoring all archived threads into the active
store if capacity permits, or by restoring a consistent pre-archive backup as a set. An older
daemon doesn't read `archive/`; don't restart it against a partly restored store.
