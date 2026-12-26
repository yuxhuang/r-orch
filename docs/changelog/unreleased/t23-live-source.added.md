The inactive SQLite export now checks constraints in the live snapshot it copies, runs one at a time, and on shutdown keeps the data directory locked until it has ended or settled.
