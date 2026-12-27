Fixed a bug in `WRITE_UNPREPARED` transactions where reads after `Prepare()` could apply merge operands from the final write batch twice.
