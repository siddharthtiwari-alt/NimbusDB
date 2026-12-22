# Day 2 · What does OK promise?

## Experiment first

Launch Day2.cmd. Its first four steps use a disposable WAL (write-ahead log). After the demonstration you enter a different database, practice.wal, beside the launcher. Type SET course distributed systems and QUIT. Run Day2.cmd again and try GET course in the final console. The demonstration repeats in a fresh temporary directory and cannot overwrite the practice file.

Before restart, the C++ process owns an unordered_map and a file descriptor. Killing the process destroys the map. The next process has a new map. It reads the same file in order and reconstructs the values. The operating system can choose a new port each time. The file path identifies the persistent state.

## Follow one write in the code

1. src/main.cpp accepts a complete line. The server processes one request at a time.
2. Store::apply in src/store.hpp validates the command. Only valid SET and successful DEL operations need a log record. Repeating SET with the same value also writes a record. GET, PING, SIZE, invalid requests and deleting a missing key leave the file unchanged.
3. Wal::append in src/wal.hpp encodes the command. LogFile::write_all in src/log_file.hpp loops because a single operating system write can accept fewer bytes than requested.
4. LogFile::sync calls _commit on Windows or fsync on POSIX. A successful write alone may leave dirty bytes in the operating system cache. A C++ stream flush alone would not give this durability boundary.
5. After sync succeeds, Store updates memory. Only then does main.cpp send OK or DELETED. A storage error escapes the request handler and stops the server. A failed network reply cannot undo a successful sync.

This is a redo log for a single-operation in-memory store. The log is currently the only persistent copy. There are no data pages, rollback protocol or multi-command transactions.

## Read the bytes

Each record is encoded explicitly in little-endian order. This avoids depending on compiler-specific struct padding.

| Offset | Bytes | Meaning |
| --- | ---: | --- |
| 0 | 4 | NDB1 format marker |
| 4 | 4 | Command length N |
| 8 | 4 | Bitwise complement of N |
| 12 | N | Original command without its newline |
| 12 + N | 4 | CRC-32 of command bytes |

SET city Pune has 13 bytes. Its length is 0D 00 00 00, its complement is F2 FF FF FF and its record occupies 29 bytes. Each corresponding length bit must be opposite. This helps catch a damaged length before the reader decides a record is incomplete. CRC-32 checks for accidental payload damage. It provides no protection against deliberate changes.

Try viewing the closed practice file in PowerShell with Format-Hex .\practice.wal. The commands are plaintext. Do not use sensitive values.

## Recovery decisions

The constructor calls Wal::replay before listening. Each verified command goes through the same parser with replaying set to true. This flag prevents logging it again. A running byte offset tracks the end of the last complete record.

| Event | Result after restart |
| --- | --- |
| Crash before any bytes of the next command | Earlier state remains |
| EOF within a plausible final record | Trim back to the last good offset and sync |
| A full valid record reached disk before the response | Apply it, even if the caller never received OK |
| Corrupt complete header, payload checksum or invalid operation | Refuse startup and report the byte offset |
| File cannot be opened or another owner holds it | Refuse startup |
| Disk fails during append or sync | Stop without a success reply. Reopen and inspect the log before retrying |

A short final record is ambiguous. It can be an interrupted append or later damage to a previously complete record. This implementation assumes an interrupted append when the remaining bytes look like a prefix. It cannot detect loss of entire valid records at the end. Backups are still essential. Never deliberately truncate a real WAL. The demo performs this operation on a disposable file to reproduce the reader's input, independently of crash timing.

## Interview practice

**Why log a deletion?** Replay would otherwise resurrect the old SET.

**Why trim an incomplete suffix?** Appending after leftover bytes would mix the damaged record with the next valid write. Recovery must restore the record boundary and reset the file position.

**What happens after a timeout?** The outcome is unknown. The server may have synced but the response may have been lost. Blind retries can overwrite a newer change. Request IDs and deduplication are future work.

**Can you guarantee survival of power loss?** The tests kill processes and inject partial records. They do not remove power. Durability depends on the OS, filesystem and storage device honoring sync. This demo does not separately sync the parent directory for a newly created file. It has no protection against losing the drive.

**What does durability cost?** A sync per mutation increases latency. Replay scans every record and the file grows without bound. Future group commit can share a sync across writes, provided replies wait for the batch. Snapshots could bound replay time.

**Is replication solved?** No. A WAL lets one node rebuild itself. Replication requires separate copies and a protocol for agreeing on order. The exclusive file lock prevents a second local server from writing the same file.

## Verify your understanding

Predict the final map after SET x 1, SET x 2, DEL x, SET y 3. How many records are replayed? Which commands become visible in SIZE? Run the experiment with a fresh file. You should recover four records, one live key y, and value 3.
