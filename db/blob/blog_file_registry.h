//  Copyright (c) Meta Platforms, Inc. and affiliates.
//  This source code is licensed under both the GPLv2 (found in the
//  COPYING file in the root directory) and Apache 2.0 License
//  (found in the LICENSE.Apache file in the root directory).

#pragma once

#include <atomic>
#include <cstdint>
#include <string>
#include <vector>

#include "port/port.h"
#include "rocksdb/rocksdb_namespace.h"
#include "rocksdb/status.h"
#include "util/hash_containers.h"

namespace ROCKSDB_NAMESPACE {

class BlobFileAddition;

// DB-level registry of the live blog WAL files: blog-format WALs that may
// hold blob records (blob_direct_write_v2). A BlobIndex carries the number of
// the file holding its blob; for a number registered here that file is in
// wal_dir (GetPath()), not in some column family's cf_paths.
//
// Readers of registered files are opened through BlobFileCache, which keys
// readers by file number in the DB's shared table cache, so every column
// family reads a given file through one cached reader. A shared blog WAL
// reader therefore must not hold column-family-owned state.
//
// Lifetime. A file stays registered while anything references it, and, in
// the instance that owns the files, on disk. One count per entry covers
// every kind of reference:
//  - the WAL's own, while the file is a live WAL (taken by
//    AddCreatedBlogFile() or AddReplayedBlogFile(), released when the WAL
//    becomes obsolete);
//  - one per column family whose Versions record the file as a blob file
//    (a promoted file; taken and released with that column family's
//    SharedBlobFileMetaData, see RefPromotedBlogFile());
//  - one per memtable that may hold BlobIndex entries into the file and is
//    still readable after leaving WAL coverage: at flush commit, for each
//    file the flush found references to (RefBlogFiles()); at a column family
//    drop, for each file in the memtable's WAL range (RefBlogFilesInRange()).
// When the count drops to zero the file is queued; TakeRetiredBlogFiles()
// removes queued files that are still unreferenced, and the caller then
// evicts the cached reader and deletes or recycles the file.
//
// The registry owns each file's name and pending file operation, which the
// read-write instance's obsolete-file purges run, and retry until done.
// Promotion records a file in the MANIFEST without copying it; once only
// references other than the WAL's remain (EndWalRole()) it is due to be
// renamed to NNNNNN.blob (MarkRenamed()). After a reopen the file's entry is
// rebuilt from that record (RefPromotedBlogFile()), and from WAL replay for
// files replayed.
//
// The functions that change references or entries are called with the DB
// mutex held, except the releases from Version and memtable destruction, the
// collection of pending renames (GetPendingRenames()), and the purge's
// renames (DBImpl::RenameFormerBlogWals()), which pin a file
// (PinBlogFileForRename()), mark its rename done (MarkRenamed()) and
// release the pin (UnpinBlogFileAfterRename()) without it; the DB mutex there
// only counts renames in flight, which DisableFileDeletions() waits for. The
// registry's own mutex protects the entries: all functions take it and may
// be called from any thread.
//
// Size invariant: a registered file never shrinks below any byte that a
// published BlobIndex references, which is what lets a cached reader only
// ever raise the size it bounds reads by (BlobFileReader::RefreshFileSize()).
// The legitimate shrinks only trim bytes past the last record that a
// published BlobIndex may reference: the truncation after the footer in
// BlogWalWriter::Close(), direct-I/O tail truncation, the recovery
// truncation of preallocated space (to the file's own size), and the
// truncation at DB close of a WAL whose last write group failed its memtable
// insert, so its sequence numbers were never published
// (DBImpl::LogWriterNumber::ClearWriter()). Retirement
// removes the file and evicts its cached reader before the file is deleted
// or reused, so no reader of the old file reads a reused one.
class BlogFileRegistry {
 public:
  // What a promotion of the file records in its BlobFileAddition besides the
  // per-column-family counts. Everything but `logical_body_size` comes from
  // the file's header.
  struct FileInfo {
    uint8_t schema_version = 0;
    // The header's escape sequence.
    std::string file_identity;
    // The header's BlobCompressionCompatibilityName, empty if it declares
    // none.
    std::string blob_compression_compatibility_name;
    // The end of the file's last record (BlogFileWriter/BlogFileReader
    // body_end_offset()). Zero until known: set when the file stops being
    // the active WAL, or from replay. Every BlobIndex into the file lies
    // below it.
    uint64_t logical_body_size = 0;
  };

  BlogFileRegistry() = default;
  ~BlogFileRegistry() = default;
  BlogFileRegistry(const BlogFileRegistry&) = delete;
  BlogFileRegistry& operator=(const BlogFileRegistry&) = delete;
  BlogFileRegistry(BlogFileRegistry&&) = delete;
  BlogFileRegistry& operator=(BlogFileRegistry&&) = delete;

  // Registers `file_number`, a WAL this DB instance just created, and takes
  // the WAL's reference.
  void AddCreatedBlogFile(uint64_t file_number, FileInfo info);
  // Registers `file_number`, a WAL replayed at open that stays alive, and
  // takes the WAL's reference. Same as AddCreatedBlogFile() except that
  // `info` is empty for a file that no memtable entry came from, and that the
  // file may already be registered: promoted before the reopen and still
  // replayed for some column family. Then only the reference is taken;
  // returns Corruption if `info` describes a different file.
  Status AddReplayedBlogFile(uint64_t file_number, FileInfo info);
  // Records the logical body size of a registered file whose body no longer
  // grows, unless it is known already (a file promoted before a reopen,
  // registered from the MANIFEST).
  void SetLogicalBodySize(uint64_t file_number, uint64_t logical_body_size);

  // Takes the reference of one column family's SharedBlobFileMetaData for
  // the promoted file `blob_file_addition` adds (a blog WAL file). An
  // unregistered file is registered from the addition: the case of MANIFEST
  // recovery. Returns Corruption if the addition contradicts a registered
  // file.
  Status RefPromotedBlogFile(const BlobFileAddition& blob_file_addition);
  // Called once MANIFEST recovery has built the Versions: unregisters the
  // files that nothing references any more (recorded, then dropped, in the
  // MANIFEST's history). Returns NotSupported if a file in `current_files`,
  // the blog WAL blob files of the current Versions, declares a blob
  // compression manager other than the built-in one
  // (GetWalBlobCompressionManager()).
  Status FinishManifestRecovery(
      const UnorderedMap<uint64_t, uint32_t>& current_files);

  // Takes a reference to every registered file numbered in
  // [min_file_number, max_file_number] that `*referenced` does not hold yet,
  // adding it to `*referenced`. Visits every registered file.
  void RefBlogFilesInRange(uint64_t min_file_number, uint64_t max_file_number,
                           UnorderedSet<uint64_t>* referenced);
  // Like RefBlogFilesInRange(), for the files among `file_numbers`; numbers
  // of unregistered files are skipped. One hashed lookup in the registry and
  // one in `*referenced` per file, however many files either holds.
  void RefBlogFiles(const std::vector<uint64_t>& file_numbers,
                    UnorderedSet<uint64_t>* referenced);
  // Releases one reference of any kind. A file whose count drops to zero is
  // queued for TakeRetiredBlogFiles(). Returns true if the file is still
  // referenced.
  bool UnrefBlogFile(uint64_t file_number);
  // Releases the WAL's reference when the WAL role ends. If references
  // remain, the file is due to be renamed; otherwise it is queued for
  // TakeRetiredBlogFiles(). Returns true if it is still referenced.
  bool EndWalRole(uint64_t file_number);
  // For a rename once the file's WAL role has ended: at run time after
  // EndWalRole(), or at startup for a file the MANIFEST no longer keeps as a
  // WAL, which holds no WAL reference: takes a reference to `file_number`,
  // marks it due to be renamed, marks a rename in progress so no concurrent
  // caller pins the same file, and copies its FileInfo, unless it is
  // unregistered, unreferenced, no longer named NNNNNN.log, already being
  // renamed, or its WAL writer has not finished closing yet; returns whether
  // it did. Every successful pin must be paired with
  // UnpinBlogFileAfterRename().
  bool PinBlogFileForRename(uint64_t file_number, FileInfo* info);
  // Releases a pin taken by PinBlogFileForRename(): clears the in-progress
  // rename flag and releases the pin's reference (queueing `file_number` for
  // TakeRetiredBlogFiles() if its reference count drops to zero). Returns true
  // if the file is still referenced.
  bool UnpinBlogFileAfterRename(uint64_t file_number);
  // Records that the WAL writer of `file_number` has finished closing. Returns
  // true on the open-to-closed transition if `file_number` is still referenced
  // and waiting in kPendingRename, so the caller can pick it up for rename even
  // if an earlier purge already called EndWalRole() and skipped the rename
  // while the writer was still open.
  bool MarkWriterClosed(uint64_t file_number);
  struct RetiredFile {
    uint64_t file_number;
    // Renamed to NNNNNN.blob; otherwise still named NNNNNN.log.
    bool renamed;
    // Recorded as a blob file at some point. Instances that do not own the
    // files may have opened it as one, so it must not be reused as a WAL.
    bool recorded;
  };
  // Removes the queued files that are still unreferenced and returns them. A
  // queued file that gained a reference since (only possible while the DB
  // opens) stays registered.
  void TakeRetiredBlogFiles(std::vector<RetiredFile>* retired);
  // Appends the files due to be renamed.
  void GetPendingRenames(std::vector<uint64_t>* renames);

  // Returns true if `file_number` is registered.
  bool IsBlogFile(uint64_t file_number) const;
  // Returns true if some registered file is referenced. A file whose last
  // reference was released stays registered, unreferenced, until
  // TakeRetiredBlogFiles() removes it. Visits every registered file in the
  // worst case.
  bool HasReferencedBlogFile() const;
  // Records that `file_number`, no longer a WAL, is (or, for an instance that
  // does not own the files, is expected to be) named NNNNNN.blob.
  void MarkRenamed(uint64_t file_number);
  // The path of `file_number` in `wal_dir`: NNNNNN.blob once MarkRenamed().
  std::string GetPath(const std::string& wal_dir, uint64_t file_number) const;
  // Sets `*size` to the logical body size of `file_number` if it is
  // registered and no longer grows; returns whether it did.
  bool GetLogicalBodySize(uint64_t file_number, uint64_t* size) const;
  // Copies the FileInfo of a registered file. Returns false if `file_number`
  // is not registered.
  bool GetFileInfo(uint64_t file_number, FileInfo* info) const;
  // Appends the numbers of all registered files.
  void GetBlogFileNumbers(std::vector<uint64_t>* file_numbers) const;
  // Returns the numbers of all registered files currently renamed to
  // NNNNNN.blob (State::kBlobOnly), regardless of reference count, without
  // erasing entries or consuming retired_.
  std::vector<uint64_t> GetRenamedBlogFiles() const;
  // Sets `*schema_version` to that of `file_number` if it is registered.
  bool GetSchemaVersion(uint64_t file_number, uint8_t* schema_version) const;

  // True once any file has been registered. Until then no memtable of this
  // DB instance can hold a BlobIndex into a blog WAL file, so read paths skip
  // resolving memtable blob indexes for it. Never reset.
  bool HasEverRegisteredBlogFile() const {
    return has_ever_registered_blog_file_.load(std::memory_order_acquire);
  }

 private:
  friend class BlogFileRegistryTest;
  friend class DBBlobDirectWriteV2PromotionTest;

  // Number of references to `file_number`, zero if it is not registered.
  uint32_t TEST_GetReferences(uint64_t file_number) const;

  enum class State : uint8_t {
    // NNNNNN.log, a WAL or not known otherwise.
    kWal,
    // NNNNNN.log, to rename to NNNNNN.blob: no longer a WAL, referenced.
    kPendingRename,
    // NNNNNN.blob.
    kBlobOnly,
  };

  struct Entry {
    FileInfo info;
    uint32_t references = 0;
    State state = State::kWal;
    // See RetiredFile::recorded.
    bool recorded = false;
    // True once the WAL's writer has finished closing (or at registration for
    // replayed and MANIFEST-recovered files, which have no active writer).
    // PinBlogFileForRename() refuses to pin until this is true.
    bool writer_closed = false;
    // True while a caller holds a rename pin from PinBlogFileForRename() until
    // UnpinBlogFileAfterRename(), preventing concurrent renames / duplicate
    // SstFileManager accounting on the same file.
    bool rename_in_progress = false;
  };

  // Hashed, so that the functions on given files cost O(1) per file under
  // the DB mutex, however many files are registered.
  using FileMap = UnorderedMap<uint64_t, Entry>;

  // Whether the file that `other_*` describe is the one `registered`
  // describes; a zero logical body size matches any.
  static Status CheckSameFile(uint64_t file_number, const FileInfo& registered,
                              uint8_t other_schema_version,
                              const std::string& other_file_identity,
                              const std::string& other_compatibility_name,
                              uint64_t other_logical_body_size);

  mutable port::Mutex mutex_;
  FileMap files_;
  std::vector<uint64_t> retired_;
  // Numbers that entered kPendingRename, not yet seen leaving it.
  std::vector<uint64_t> pending_;
  std::atomic<bool> has_ever_registered_blog_file_{false};
};

}  // namespace ROCKSDB_NAMESPACE
