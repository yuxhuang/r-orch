Inactive: the SQLite event store, which nothing uses yet, can now stop in order. It records in `spool/events-at-stop` the event numbers it could not write, and the next start marks them as a gap.
