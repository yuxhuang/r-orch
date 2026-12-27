The inactive SQLite saved dispatch state is now synced to disk before a save returns, also with `synchronous = NORMAL` and while readers are open. The installed daemon does not use this path.
