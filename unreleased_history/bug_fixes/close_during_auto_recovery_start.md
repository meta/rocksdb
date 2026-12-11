Fixed a crash (`std::terminate()`) in DB close when a retryable background error started a new automatic recovery while an earlier recovery thread was being joined and the DB was closing.
