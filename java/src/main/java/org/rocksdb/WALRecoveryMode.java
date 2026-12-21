// Copyright (c) 2011-present, Facebook, Inc.  All rights reserved.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

package org.rocksdb;

/**
 * The WAL Recover Mode
 */
public enum WALRecoveryMode {
  /**
   * Original levelDB recovery
   * <p>
   * We tolerate incomplete record in trailing data on all logs
   * Use case : This is legacy behavior (default)
   * Blog-format WALs follow legacy WALs here: a torn last record and a
   * recycled WAL's stale tail are tolerated. In a non-recycled WAL, a
   * complete record that fails its checksum refuses to open the DB, even at
   * the end of the newest WAL. In a recycled WAL, such a record with no
   * record boundary after it is tolerated, because the tail can mix a torn
   * record of the current incarnation with stale bytes of a previous one.
   * Damage with a record boundary beyond it also refuses to open the DB.
   */
  TolerateCorruptedTailRecords((byte)0x00),

  /**
   * Recover from clean shutdown
   * <p>
   * We don't expect to find any corruption in the WAL
   * Use case : This is ideal for unit tests and rare applications that
   * can require high consistency guarantee
   */
  AbsoluteConsistency((byte)0x01),

  /**
   * Recover to point-in-time consistency
   * We stop the WAL playback on discovering WAL inconsistency
   * Use case : Ideal for systems that have disk controller cache like
   * hard disk, SSD without super capacitor that store related data
   */
  PointInTimeRecovery((byte)0x02),

  /**
   * Recovery after a disaster
   * We ignore any corruption in the WAL and try to salvage as much data as
   * possible
   * Use case : Ideal for last ditch effort to recover data or systems that
   * operate with low grade unrelated data
   * Corruption and I/O errors are ignored: an unreadable device truncates
   * replay like a torn tail rather than failing the open, matching legacy
   * WALs. A WAL written in an unsupported format still fails the open.
   */
  SkipAnyCorruptedRecords((byte)0x03);

  private final byte value;

  WALRecoveryMode(final byte value) {
    this.value = value;
  }

  /**
   * <p>Returns the byte value of the enumerations value.</p>
   *
   * @return byte representation
   */
  public byte getValue() {
    return value;
  }

  /**
   * <p>Get the WALRecoveryMode enumeration value by
   * passing the byte identifier to this method.</p>
   *
   * @param byteIdentifier of WALRecoveryMode.
   *
   * @return WALRecoveryMode instance.
   *
   * @throws IllegalArgumentException If WALRecoveryMode cannot be found for the
   *   provided byteIdentifier
   */
  public static WALRecoveryMode getWALRecoveryMode(final byte byteIdentifier) {
    for (final WALRecoveryMode walRecoveryMode : WALRecoveryMode.values()) {
      if (walRecoveryMode.getValue() == byteIdentifier) {
        return walRecoveryMode;
      }
    }

    throw new IllegalArgumentException(
        "Illegal value provided for WALRecoveryMode.");
  }
}
