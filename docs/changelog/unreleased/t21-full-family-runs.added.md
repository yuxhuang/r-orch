The unfinished offline importer now retains native Runs with exact source payloads, deterministic claim tuples and independent allocation watermarks. Legacy process identities are ignored at both checked read boundaries; state, events, attachments and completion remain unfinished.

Variable-length legacy Run planning keys and branches use private anonymous scratch while preserving exact chronology and resume checks.

Preflight reads every stored branch span before destination writes, including branches without matching Runs.
