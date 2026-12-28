A stop of the not yet active SQLite daemon now starts its 10-second write cutoff as soon as it is admitted, so a dispatch state still waiting to be saved at startup is not written after the cutoff.
