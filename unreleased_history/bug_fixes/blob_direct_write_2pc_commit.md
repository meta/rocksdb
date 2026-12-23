Fixed blob direct write with WriteCommitted transactions: the commit batch was rewritten so that its prepared values reached the WAL again, and the next open failed with NotSupported.
