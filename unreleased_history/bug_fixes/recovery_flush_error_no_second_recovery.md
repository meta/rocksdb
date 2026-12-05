Fixed automatic error recovery sometimes starting a second recovery for the same error when the DB has event listeners. The DB could then make more recovery attempts than `max_bgerror_resume_count`.
