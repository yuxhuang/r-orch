Recovering an oversized finish file no longer holds the finish spool's lock while its content is read, so a concurrent persist is not delayed by the size of the file.
