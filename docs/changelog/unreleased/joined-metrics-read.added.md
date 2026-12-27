The inactive joined owner can answer `metrics.get` with the last scheduler tick it holds, or `null` before the first; no connection reaches it and nothing records a tick there yet.
