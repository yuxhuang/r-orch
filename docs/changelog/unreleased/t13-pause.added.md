Add an inactive SQLite transaction that pauses a goal and cancels its pending autonomous tasks in one write, refusing the whole pause while one of them holds a run lease.
