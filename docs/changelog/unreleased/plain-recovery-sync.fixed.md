The inactive SQLite restore recovery step now syncs the data directory before it removes any temporary marker file, and syncs it again afterwards; nothing calls it yet, so restore is not available.
