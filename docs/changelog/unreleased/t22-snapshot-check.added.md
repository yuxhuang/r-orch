Add the SQLite integrity check, full or quick, for future database verification; it refuses a read-only handle, on which SQLite would skip CHECK constraints.
