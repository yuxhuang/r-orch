Share an in-flight SQLite disk measurement between concurrent checks, so healthy storage is no longer refused because another check is running; a stalled measurement still refuses its callers.
