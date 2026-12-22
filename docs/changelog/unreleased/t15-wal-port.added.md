The SQLite writer, which `orch import` already uses, now counts what is left to copy in its write-ahead log; nothing runs the new checkpoint report yet.
