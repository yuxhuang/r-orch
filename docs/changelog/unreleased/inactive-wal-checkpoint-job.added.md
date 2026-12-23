Add the maintenance job that decides when to checkpoint the SQLite write-ahead log, by time and by backlog, and reports calls that keep failing; the daemon does not run it yet.
