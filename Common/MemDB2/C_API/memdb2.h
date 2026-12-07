/*
 * Copyright (c) 2026 Martin Harvey <martin_c_harvey@hotmail.com>
 *
 * Permission is hereby granted, free of charge, to any person obtaining a copy of
 * this software and associated documentation files (the "Software"), to deal in
 * the Software without restriction, including without limitation the rights to
 * use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies
 * of the Software, and to permit persons to whom the Software is furnished to do
 * so, subject to the following conditions:
 *
 * The above copyright notice and this permission notice shall be included in
 * all copies or substantial portions of the Software.
 *
 * THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
 * IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
 * FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
 * AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
 * LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
 * FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
 * IN THE SOFTWARE.
 */

/*
 * memdb2.h - C API for MemDB2.
 *
 * Implemented in Delphi by MemDB2CApi.pas and exported from the MemDB2 DLL.
 * API version: MDB_API_VERSION (check mdb_api_version() at run time).
 *
 * ---------------------------------------------------------------------------
 * Rules
 * ---------------------------------------------------------------------------
 *
 * Calling convention
 *   Every function is cdecl (MDB_CALL).
 *
 * Errors
 *   Every function except mdb_api_version, mdb_last_error_code and
 *   mdb_last_error_message returns an int32_t status: MDB_OK (0) on success,
 *   or a negative MDB_ERR_* code. The library never lets an exception escape.
 *   After a failure, mdb_last_error_message() gives a UTF-8 description of the
 *   most recent failure on the calling thread (stored per thread, so threads
 *   do not overwrite each other's messages). A successful call clears it.
 *   Messages longer than 1023 bytes are truncated.
 *
 *   MDB_ERR_CONCURRENCY means the operation clashed with another transaction;
 *   roll back and retry. MDB_ERR_API means the call was not valid in the
 *   current state (for example reading a field with no row selected).
 *
 * Handles
 *   Every object is an opaque 64 bit handle (mdb_handle). 0 is never valid.
 *   A closed, stale or wrong type handle is rejected with MDB_ERR_BAD_HANDLE
 *   or MDB_ERR_WRONG_HANDLE_TYPE; it is never dereferenced.
 *
 *   Ownership tree. Closing a handle closes everything beneath it first:
 *
 *       database
 *         session
 *           transaction
 *             table metadata / table data / foreign key objects
 *
 *   Closing (or rolling back) a transaction that has not been committed rolls
 *   it back. mdb_txn_rollback always finishes the transaction: its handle
 *   and its child handles are closed.
 *
 *   mdb_txn_commit first closes the transaction's table / foreign key
 *   handles (MemDB2 will not commit while they are open), then commits:
 *     - success: the transaction handle is closed.
 *     - failure: as in MemDB2, the transaction stays open and its handle
 *       stays valid. Roll it back with mdb_txn_rollback, or retry.
 *   While a commit is running, any other use of that transaction handle
 *   (including closing it, or a parent, from another thread) fails with
 *   MDB_ERR_HANDLE_BUSY, and the parent session / database stay open.
 *
 *   Search keys and string lists are independent: they belong to nobody and
 *   stay valid until you mdb_close them, even after the transaction that
 *   produced a string list has finished.
 *
 *   mdb_close(h) closes any kind of handle. The specific close functions
 *   (mdb_db_close, mdb_session_close) also check the handle type.
 *
 * Strings
 *   All strings are UTF-8, NUL terminated, in both directions. Names and
 *   values are copied on the way in; the caller keeps ownership.
 *   Input strings must be valid UTF-8.
 *
 *   Output strings use a caller supplied buffer:
 *     - buf == NULL: size query. *out_len is set to the length in bytes,
 *       excluding the terminating NUL. Returns MDB_OK.
 *     - buf too small (buf_size < *out_len + 1): returns
 *       MDB_ERR_BUFFER_TOO_SMALL, sets *out_len, copies nothing.
 *     - otherwise the string and a terminating NUL are copied, and *out_len
 *       is set to the length excluding the NUL.
 *
 * Blobs
 *   mdb_data_read_blob: same buffer pattern as strings, but with no NUL:
 *   buf == NULL queries the size; a buffer smaller than the blob gives
 *   MDB_ERR_BUFFER_TOO_SMALL.
 *   mdb_data_read_blob_prefix: copies as much of the start of the blob as
 *   fits in buf (useful for headers, or blobs too big to read in one go on
 *   32 bit), and reports the full size as uint64_t.
 *   Writes copy the bytes; the caller keeps ownership of its buffer.
 *   An empty blob (size 0) is a valid value, distinct from no row.
 *   Blobs can be indexed and used in search keys (mdb_key_add_blob).
 *
 * NULLs (since API version 4)
 *   A database opened with MDB_OPEN_SQL_NULLS works in SQL NULL mode:
 *     - fields of a newly appended row start as NULL;
 *     - a typed read (mdb_data_read_int32 ... _blob_prefix) of a NULL field
 *       returns MDB_ERR_NULL, with *out_value / *out_len set to 0;
 *     - mdb_data_read_is_null tests for NULL, mdb_data_write_null sets it,
 *       and mdb_key_add_null searches for it;
 *     - a UNIQUE index allows any number of rows whose key contains a NULL;
 *       MDB_INDEX_NOT_NULL forbids NULLs in the indexed fields;
 *     - NULLs sort before all values in an index.
 *   Without the flag the database is in compatibility mode, for programs
 *   written before NULLs existed:
 *     - fields of a newly appended row start as zero / empty;
 *     - NULLs stored by SQL NULL mode programs read as zero / empty, and
 *       MDB_ERR_NULL is never returned;
 *     - writing or searching for a NULL fails with MDB_ERR_API;
 *     - new indexes get MDB_INDEX_NOT_NULL automatically;
 *     - new foreign keys use strict matching (see Foreign keys below).
 *   The mode belongs to the open database handle, not the files: the same
 *   database can be opened in either mode.
 *   Note: once a database has been written by API version 4 or later, older
 *   versions of the DLL cannot read it.
 *
 * Booleans
 *   Returned as int32_t: 0 = false, 1 = true.
 *
 * Threading
 *   A database handle may be shared between threads, and each thread may open
 *   its own sessions. A session, and the transactions and objects beneath it,
 *   must only be used by one thread at a time. Do not close a database while
 *   other threads are still using its sessions.
 *
 * Shutdown
 *   Call mdb_shutdown() (or close every database yourself) before unloading
 *   the DLL with FreeLibrary. Each open database runs a journal thread that
 *   must be stopped while the DLL is still loaded; this cannot be done safely
 *   during unload itself (Windows holds the loader lock), so the DLL does not
 *   try. At process exit Windows ends those threads, so no call is needed then.
 */

#ifndef MEMDB2_H
#define MEMDB2_H

#include <stddef.h>
#include <stdint.h>

#ifdef _WIN32
  #define MDB_CALL __cdecl
  #ifdef MDB_BUILDING_DLL
    #define MDB_API __declspec(dllexport)
  #else
    #define MDB_API __declspec(dllimport)
  #endif
#else
  #define MDB_CALL
  #define MDB_API
#endif

#ifdef __cplusplus
extern "C" {
#endif

#define MDB_API_VERSION 5   /* 2: mdb_data_read_blob_prefix, mdb_key_add_blob
                               3: mdb_db_open_ex, mdb_db_checkpoint_ex
                               4: SQL NULLs (MDB_OPEN_SQL_NULLS, MDB_ERR_NULL,
                                  mdb_data_read_is_null, mdb_data_write_null,
                                  mdb_key_add_null), MDB_INDEX_NOT_NULL,
                                  mdb_fk_get_strict_match,
                                  mdb_fk_set_strict_match
                               5: mdb_data_find_near, MDB_ACCESS_READ_RW_SHARE,
                                  MDB_ACCESS_WRITE_RW_SHARE */

typedef uint64_t mdb_handle;

/* Same layout as the Windows GUID / Delphi TGUID. */
typedef struct mdb_guid {
    uint32_t data1;
    uint16_t data2;
    uint16_t data3;
    uint8_t  data4[8];
} mdb_guid;

/* Status codes. */
#define MDB_OK                      0
#define MDB_ERR_INVALID_ARG        -1   /* NULL pointer, bad enum value, out of range */
#define MDB_ERR_BAD_HANDLE         -2   /* not a live handle */
#define MDB_ERR_WRONG_HANDLE_TYPE  -3   /* live handle of another kind */
#define MDB_ERR_NOT_FOUND          -4   /* no such table, foreign key, field or index */
#define MDB_ERR_BUFFER_TOO_SMALL   -5   /* see Strings / Blobs above */
#define MDB_ERR_TYPE_MISMATCH      -6   /* field is not the type requested */
#define MDB_ERR_DB_STATE           -7   /* database could not open, or is in an error state */
#define MDB_ERR_HANDLE_BUSY        -8   /* transaction is mid-commit in another call */
#define MDB_ERR_API               -10   /* call not valid in the current state */
#define MDB_ERR_CONCURRENCY       -11   /* clash with another transaction: roll back, retry */
#define MDB_ERR_CONSISTENCY       -12   /* consistency check failed */
#define MDB_ERR_INTERNAL          -13   /* internal error */
#define MDB_ERR_DB                -14   /* other database error */
#define MDB_ERR_OUT_OF_MEMORY     -15
#define MDB_ERR_NULL              -16   /* field is NULL (SQL NULL mode only) */
#define MDB_ERR_UNEXPECTED        -99   /* any other failure */

/* Field types. */
#define MDB_FT_INT32   0
#define MDB_FT_UINT32  1
#define MDB_FT_INT64   2
#define MDB_FT_UINT64  3
#define MDB_FT_STRING  4
#define MDB_FT_DOUBLE  5
#define MDB_FT_BLOB    6
#define MDB_FT_GUID    7

/* Transaction access modes. Transactions run together in groups: readers
   in MDB_ACCESS_READ_SHARED with each other; MDB_ACCESS_READ_RW_SHARE and
   MDB_ACCESS_WRITE_RW_SHARE with each other; MDB_ACCESS_WRITE_EXCLUSIVE on
   its own. Transactions in the shared write group can fail with a
   concurrency error because of another transaction's change (retry them).
   MDB_ACCESS_READ_SHARED      read only; blocks writers while it runs.
   MDB_ACCESS_WRITE_EXCLUSIVE  read and write, alone.
   MDB_ACCESS_WRITE_RW_SHARE   read and write, alongside other shared
                               writers and readers. Same value as the
                               original name MDB_ACCESS_READ_WRITE_SHARED,
                               which remains valid.
   MDB_ACCESS_READ_RW_SHARE    read only, alongside shared writers. Since
                               API version 5. */
#define MDB_ACCESS_READ_SHARED        0
#define MDB_ACCESS_WRITE_EXCLUSIVE    1
#define MDB_ACCESS_READ_WRITE_SHARED  2
#define MDB_ACCESS_WRITE_RW_SHARE     2
#define MDB_ACCESS_READ_RW_SHARE      3

/* Transaction sync modes. */
#define MDB_SYNC_LAZY_WRITE     0
#define MDB_SYNC_FLUSH_BUFFERS  1

/* Transaction isolation levels. */
#define MDB_ISO_READ_COMMITTED   0
#define MDB_ISO_REPEATABLE_READ  1   /* MemDB2's default */
#define MDB_ISO_SNAPSHOT         2
#define MDB_ISO_SERIALISABLE     3

/* Navigation positions. Edge searches accept only FIRST and LAST. */
#define MDB_POS_FIRST     0
#define MDB_POS_LAST      1
#define MDB_POS_NEXT      2
#define MDB_POS_PREVIOUS  3

/* Index attribute flags (combine with |). */
#define MDB_INDEX_UNIQUE     1   /* rows whose key contains a NULL are exempt */
#define MDB_INDEX_NOT_ZERO   2   /* key may not be all zero / empty (a NULL is not zero) */
#define MDB_INDEX_NOT_EMPTY  MDB_INDEX_NOT_ZERO   /* old name */
#define MDB_INDEX_NOT_NULL   4   /* no NULLs in the indexed fields. Since API version 4 */

/* Session temporary storage. */
#define MDB_TEMP_MEMORY  0
#define MDB_TEMP_DISK    1

/* Database phases (mdb_db_state). */
#define MDB_PHASE_NULL                        0
#define MDB_PHASE_INIT                        1
#define MDB_PHASE_INIT_CHECKPOINT             2
#define MDB_PHASE_RUNNING                     3
#define MDB_PHASE_RUNNING_ERROR               4   /* open, but commits fail */
#define MDB_PHASE_CLOSING_WAIT_CLIENTS        5
#define MDB_PHASE_CLOSING_WAIT_CLIENTS_ERROR  6
#define MDB_PHASE_CLOSING_WAIT_PERSIST        7
#define MDB_PHASE_CLOSED                      8
#define MDB_PHASE_CLOSED_ERROR                9

/* mdb_db_open_ex flags (combine with |). */
#define MDB_OPEN_ASYNC               1   /* return at once; load in background */
#define MDB_OPEN_NO_AUTO_CHECKPOINT  2   /* no automatic checkpoint on load */
#define MDB_OPEN_SQL_NULLS           4   /* SQL NULL mode (see NULLs above). Since API version 4 */

/* mdb_db_checkpoint_ex flags. */
#define MDB_CHECKPOINT_ASYNC         1   /* see mdb_db_checkpoint_ex */

/* ---------------------------------------------------------------------------
 * General
 * ------------------------------------------------------------------------- */

/* Returns MDB_API_VERSION of the DLL. */
MDB_API int32_t MDB_CALL mdb_api_version(void);

/* Status of the most recent failure on this thread (MDB_OK if the last call
   succeeded). */
MDB_API int32_t MDB_CALL mdb_last_error_code(void);

/* Message for the most recent failure on this thread. Does not clear it. */
MDB_API int32_t MDB_CALL mdb_last_error_message(char *buf, size_t buf_size, size_t *out_len);

/* Close any handle, and everything beneath it. */
MDB_API int32_t MDB_CALL mdb_close(mdb_handle handle);

/* Close every open handle (databases, rolling back open transactions; keys;
   string lists). Call before FreeLibrary. Safe to call when nothing is open. */
MDB_API int32_t MDB_CALL mdb_shutdown(void);

/* ---------------------------------------------------------------------------
 * Database
 * ------------------------------------------------------------------------- */

/* Open (or create) the database stored in folder 'path'. Synchronous.
   Same as mdb_db_open_ex(path, 0, out_db).
   On MDB_ERR_DB_STATE with *out_db != 0, the database opened in an error
   state: it can be read, but commits will fail. Close it when done. */
MDB_API int32_t MDB_CALL mdb_db_open(const char *path, mdb_handle *out_db);

/* As mdb_db_open, with MDB_OPEN_* flags. Since API version 3.
     MDB_OPEN_SQL_NULLS: open in SQL NULL mode (see NULLs above). Without it
       the database is opened in compatibility mode. Since API version 4.
     MDB_OPEN_NO_AUTO_CHECKPOINT: on load, MemDB2 normally writes a checkpoint
       when the incremental journal files have grown large relative to the
       last checkpoint. This flag turns that off (a new, empty database is
       still checkpointed). Use mdb_db_checkpoint_ex to checkpoint later.
     MDB_OPEN_ASYNC: returns MDB_OK and a handle as soon as loading has
       started. Loading (and any automatic checkpoint) continues on the
       journal thread. mdb_db_state reports MDB_PHASE_INIT or
       MDB_PHASE_INIT_CHECKPOINT while loading, then MDB_PHASE_RUNNING (or
       MDB_PHASE_RUNNING_ERROR); MDB_PHASE_CLOSED_ERROR means the load failed
       (see mdb_db_last_error, then close the handle). mdb_session_open and
       mdb_db_close wait for loading to finish, so a session can be opened
       straight away. Load errors are not reported by this call. */
MDB_API int32_t MDB_CALL mdb_db_open_ex(const char *path, int32_t flags, mdb_handle *out_db);

MDB_API int32_t MDB_CALL mdb_db_close(mdb_handle db);

/* Write a checkpoint. Same as mdb_db_checkpoint_ex(db, 0).
   MDB_ERR_DB_STATE if the database is not running (still loading, closing,
   or in an error state). */
MDB_API int32_t MDB_CALL mdb_db_checkpoint(mdb_handle db);

/* Write a checkpoint, with MDB_CHECKPOINT_* flags. Since API version 3.
   Synchronous checkpoint (flags 0): no transaction can commit while it runs.
   MDB_CHECKPOINT_ASYNC: the call still blocks the caller until the
   checkpoint has been written (unlike MDB_OPEN_ASYNC), but other
   transactions can proceed at the same time. Only transactions using
   MDB_ACCESS_WRITE_RW_SHARE (MDB_ACCESS_READ_WRITE_SHARED) or
   MDB_ACCESS_READ_RW_SHARE can run while it is written; others wait.
   WARNING: after an asynchronous checkpoint the order in which rows are
   visited without an index (mdb_data_locate with no index name, below
   MDB_ISO_SNAPSHOT) may change permanently. Index order is unaffected. */
MDB_API int32_t MDB_CALL mdb_db_checkpoint_ex(mdb_handle db, int32_t flags);
MDB_API int32_t MDB_CALL mdb_db_state(mdb_handle db, int32_t *out_phase);
/* Reason for the database's most recent move to an error phase ("" if none). */
MDB_API int32_t MDB_CALL mdb_db_last_error(mdb_handle db, char *buf, size_t buf_size, size_t *out_len);

/* ---------------------------------------------------------------------------
 * Session
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_session_open(mdb_handle db, mdb_handle *out_session);
MDB_API int32_t MDB_CALL mdb_session_close(mdb_handle session);
MDB_API int32_t MDB_CALL mdb_session_get_temp_storage(mdb_handle session, int32_t *out_mode);
MDB_API int32_t MDB_CALL mdb_session_set_temp_storage(mdb_handle session, int32_t mode);

/* ---------------------------------------------------------------------------
 * Transaction, and database level operations within it
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_txn_begin(mdb_handle session, int32_t access, int32_t sync,
                                       int32_t isolation, mdb_handle *out_txn);
/* On failure the transaction stays open: call mdb_txn_rollback (or retry). */
MDB_API int32_t MDB_CALL mdb_txn_commit(mdb_handle txn);
MDB_API int32_t MDB_CALL mdb_txn_rollback(mdb_handle txn);

MDB_API int32_t MDB_CALL mdb_txn_create_table(mdb_handle txn, const char *name);
MDB_API int32_t MDB_CALL mdb_txn_create_foreign_key(mdb_handle txn, const char *name);
MDB_API int32_t MDB_CALL mdb_txn_rename_entity(mdb_handle txn, const char *old_name, const char *new_name);
MDB_API int32_t MDB_CALL mdb_txn_delete_entity(mdb_handle txn, const char *name);
/* Names of all tables and foreign keys, as a string list handle. */
MDB_API int32_t MDB_CALL mdb_txn_entity_names(mdb_handle txn, mdb_handle *out_list);

/* Open an object on a table or foreign key. MDB_ERR_NOT_FOUND if there is no
   entity of that kind with that name. The handle belongs to the transaction. */
MDB_API int32_t MDB_CALL mdb_txn_open_table_meta(mdb_handle txn, const char *name, mdb_handle *out_meta);
MDB_API int32_t MDB_CALL mdb_txn_open_table_data(mdb_handle txn, const char *name, mdb_handle *out_data);
MDB_API int32_t MDB_CALL mdb_txn_open_foreign_key(mdb_handle txn, const char *name, mdb_handle *out_fk);

/* ---------------------------------------------------------------------------
 * Table metadata
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_meta_create_field(mdb_handle meta, const char *name, int32_t field_type);
MDB_API int32_t MDB_CALL mdb_meta_delete_field(mdb_handle meta, const char *name);
MDB_API int32_t MDB_CALL mdb_meta_rename_field(mdb_handle meta, const char *old_name, const char *new_name);
/* MDB_ERR_NOT_FOUND if there is no such field. */
MDB_API int32_t MDB_CALL mdb_meta_field_type(mdb_handle meta, const char *name, int32_t *out_type);
MDB_API int32_t MDB_CALL mdb_meta_field_names(mdb_handle meta, mdb_handle *out_list);

/* attrs: MDB_INDEX_* flags. In compatibility mode MDB_INDEX_NOT_NULL is
   added automatically (mdb_meta_index_info reports it). */
MDB_API int32_t MDB_CALL mdb_meta_create_index(mdb_handle meta, const char *name,
                                               const char *field_name, int32_t attrs);
MDB_API int32_t MDB_CALL mdb_meta_create_multi_index(mdb_handle meta, const char *name,
                                                     const char *const *field_names,
                                                     int32_t field_count, int32_t attrs);
MDB_API int32_t MDB_CALL mdb_meta_delete_index(mdb_handle meta, const char *name);
MDB_API int32_t MDB_CALL mdb_meta_rename_index(mdb_handle meta, const char *old_name, const char *new_name);
/* Indexed field names (in order) as a string list handle, plus MDB_INDEX_*
   flags. MDB_ERR_NOT_FOUND if there is no such index. */
MDB_API int32_t MDB_CALL mdb_meta_index_info(mdb_handle meta, const char *name,
                                             mdb_handle *out_field_list, int32_t *out_attrs);
MDB_API int32_t MDB_CALL mdb_meta_index_names(mdb_handle meta, mdb_handle *out_list);

/* ---------------------------------------------------------------------------
 * Table data: navigation and editing
 *
 * A table data handle is a cursor. Navigation selects a row; *out_found is 0
 * when there is no (further) row. Field reads and writes act on the selected
 * row, or on the new row after mdb_data_append. Writes must be posted
 * (mdb_data_post) or discarded (mdb_data_discard) before navigating again.
 * ------------------------------------------------------------------------- */

/* index_name NULL or "" walks rows in storage order; otherwise in index order.
   Storage order is only kept for transactions below MDB_ISO_SNAPSHOT: at
   MDB_ISO_SNAPSHOT and MDB_ISO_SERIALISABLE, NULL or "" walks an internal
   index instead, so rows are not visited in the order they were written.
   An asynchronous checkpoint (mdb_db_checkpoint_ex) can also permanently
   change storage order. For a stable order, name an index. */
MDB_API int32_t MDB_CALL mdb_data_locate(mdb_handle data, int32_t pos, const char *index_name,
                                         int32_t *out_found);
/* Find a row whose index fields equal the key (one value per indexed field). */
MDB_API int32_t MDB_CALL mdb_data_find(mdb_handle data, const char *index_name, mdb_handle key,
                                       int32_t *out_found);
/* Find the first (MDB_POS_FIRST) or last (MDB_POS_LAST) row equal to the key.
   Continue with mdb_data_locate(MDB_POS_NEXT / MDB_POS_PREVIOUS, same index),
   checking the index fields, to visit all matching rows. */
MDB_API int32_t MDB_CALL mdb_data_find_edge(mdb_handle data, int32_t pos, const char *index_name,
                                            mdb_handle key, int32_t *out_found);
/* Inexact find: selects the row equal to the key if there is one, otherwise
   one of the two rows either side of where the key would be: the last row
   below it or the first row above it (which one is not defined). Step with
   mdb_data_locate(MDB_POS_NEXT / MDB_POS_PREVIOUS, same index) at most once
   to reach the side you want, comparing the index fields to tell where you
   are. *out_found is 0 only when the index has no rows visible to the
   transaction. With duplicate keys, an exact match may select any of them;
   use mdb_data_find_edge for the first or last.
   The key must have a value for every indexed field. To search on leading
   fields only, put a value below every real one in the trailing fields
   (in SQL NULL mode, mdb_key_add_null: NULLs sort before all values) and
   step forward. Since API version 5. */
MDB_API int32_t MDB_CALL mdb_data_find_near(mdb_handle data, const char *index_name, mdb_handle key,
                                            int32_t *out_found);
MDB_API int32_t MDB_CALL mdb_data_row_selected(mdb_handle data, int32_t *out_selected);
MDB_API int32_t MDB_CALL mdb_data_append(mdb_handle data);
MDB_API int32_t MDB_CALL mdb_data_post(mdb_handle data);
MDB_API int32_t MDB_CALL mdb_data_discard(mdb_handle data);
/* Delete the selected row. auto_inc != 0: the cursor moves on to the next row
   in the direction of travel (check mdb_data_row_selected); 0: no row is
   selected afterwards. */
MDB_API int32_t MDB_CALL mdb_data_delete(mdb_handle data, int32_t auto_inc);

/* ---------------------------------------------------------------------------
 * Table data: field values. Reads check the field's type (MDB_ERR_TYPE_MISMATCH).
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_data_read_int32(mdb_handle data, const char *field, int32_t *out_value);
MDB_API int32_t MDB_CALL mdb_data_read_uint32(mdb_handle data, const char *field, uint32_t *out_value);
MDB_API int32_t MDB_CALL mdb_data_read_int64(mdb_handle data, const char *field, int64_t *out_value);
MDB_API int32_t MDB_CALL mdb_data_read_uint64(mdb_handle data, const char *field, uint64_t *out_value);
MDB_API int32_t MDB_CALL mdb_data_read_double(mdb_handle data, const char *field, double *out_value);
MDB_API int32_t MDB_CALL mdb_data_read_guid(mdb_handle data, const char *field, mdb_guid *out_value);
MDB_API int32_t MDB_CALL mdb_data_read_string(mdb_handle data, const char *field,
                                              char *buf, size_t buf_size, size_t *out_len);
MDB_API int32_t MDB_CALL mdb_data_read_blob(mdb_handle data, const char *field,
                                            void *buf, size_t buf_size, size_t *out_len);
/* Copies min(buf_size, blob size) bytes from the start of the blob into buf
   and sets *out_copied. *out_total (may be NULL) gets the full blob size.
   buf may be NULL only when buf_size == 0 (size query). Since API version 2. */
MDB_API int32_t MDB_CALL mdb_data_read_blob_prefix(mdb_handle data, const char *field,
                                                   void *buf, size_t buf_size,
                                                   size_t *out_copied, uint64_t *out_total);

MDB_API int32_t MDB_CALL mdb_data_write_int32(mdb_handle data, const char *field, int32_t value);
MDB_API int32_t MDB_CALL mdb_data_write_uint32(mdb_handle data, const char *field, uint32_t value);
MDB_API int32_t MDB_CALL mdb_data_write_int64(mdb_handle data, const char *field, int64_t value);
MDB_API int32_t MDB_CALL mdb_data_write_uint64(mdb_handle data, const char *field, uint64_t value);
MDB_API int32_t MDB_CALL mdb_data_write_double(mdb_handle data, const char *field, double value);
MDB_API int32_t MDB_CALL mdb_data_write_guid(mdb_handle data, const char *field, const mdb_guid *value);
MDB_API int32_t MDB_CALL mdb_data_write_string(mdb_handle data, const char *field, const char *value);
/* value may be NULL only when len == 0 (empty blob). */
MDB_API int32_t MDB_CALL mdb_data_write_blob(mdb_handle data, const char *field,
                                             const void *value, size_t len);

/* NULLs. Since API version 4.
   mdb_data_read_is_null: *out_is_null = 1 if the field is NULL. Any field
     type. Always 0 in compatibility mode.
   mdb_data_write_null: set the field to NULL. MDB_ERR_API in compatibility
     mode. Writing any value clears the NULL. */
MDB_API int32_t MDB_CALL mdb_data_read_is_null(mdb_handle data, const char *field, int32_t *out_is_null);
MDB_API int32_t MDB_CALL mdb_data_write_null(mdb_handle data, const char *field);

/* ---------------------------------------------------------------------------
 * Search keys: one value per indexed field, in index order.
 * Blob key values are copied into the key, so the caller's buffer can be
 * reused at once. Blob indexes order by length first, then by an internal
 * byte comparison, so they suit exact-match searches (mdb_data_find); edge
 * and near searches on a blob index do not follow lexicographic byte order.
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_key_create(mdb_handle *out_key);
MDB_API int32_t MDB_CALL mdb_key_clear(mdb_handle key);
MDB_API int32_t MDB_CALL mdb_key_count(mdb_handle key, int32_t *out_count);
MDB_API int32_t MDB_CALL mdb_key_add_int32(mdb_handle key, int32_t value);
MDB_API int32_t MDB_CALL mdb_key_add_uint32(mdb_handle key, uint32_t value);
MDB_API int32_t MDB_CALL mdb_key_add_int64(mdb_handle key, int64_t value);
MDB_API int32_t MDB_CALL mdb_key_add_uint64(mdb_handle key, uint64_t value);
MDB_API int32_t MDB_CALL mdb_key_add_double(mdb_handle key, double value);
MDB_API int32_t MDB_CALL mdb_key_add_guid(mdb_handle key, const mdb_guid *value);
MDB_API int32_t MDB_CALL mdb_key_add_string(mdb_handle key, const char *value);
/* value may be NULL only when len == 0 (empty blob). Since API version 2. */
MDB_API int32_t MDB_CALL mdb_key_add_blob(mdb_handle key, const void *value, size_t len);
/* A NULL key value of the given MDB_FT_* type: finds rows whose field is NULL
   (index lookups treat NULLs as equal). Using it in a search fails with
   MDB_ERR_API in compatibility mode. Since API version 4. */
MDB_API int32_t MDB_CALL mdb_key_add_null(mdb_handle key, int32_t field_type);

/* ---------------------------------------------------------------------------
 * Foreign keys: the child table's index references the parent table's index.
 * The parent index must have MDB_INDEX_UNIQUE and MDB_INDEX_NOT_NULL
 * (MDB_ERR_API otherwise). Violations are reported when the transaction
 * commits, as MDB_ERR_CONSISTENCY.
 *
 * Matching of child keys that contain NULLs (since API version 4):
 *   non-strict (SQL default / MATCH SIMPLE): a child key containing any NULL
 *     is not checked.
 *   strict (SQL MATCH FULL): an all-NULL child key is not checked; a partly
 *     NULL key never matches, so it fails.
 * New foreign keys are non-strict in SQL NULL mode and strict in
 * compatibility mode. Keys created before API version 4 are strict.
 * Changing the setting re-checks every child row when the transaction commits.
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_fk_set_referencing_child(mdb_handle fk, const char *table_name,
                                                      const char *index_name);
MDB_API int32_t MDB_CALL mdb_fk_set_referenced_parent(mdb_handle fk, const char *table_name,
                                                      const char *index_name);
MDB_API int32_t MDB_CALL mdb_fk_get_child_table(mdb_handle fk, char *buf, size_t buf_size, size_t *out_len);
MDB_API int32_t MDB_CALL mdb_fk_get_child_index(mdb_handle fk, char *buf, size_t buf_size, size_t *out_len);
MDB_API int32_t MDB_CALL mdb_fk_get_parent_table(mdb_handle fk, char *buf, size_t buf_size, size_t *out_len);
MDB_API int32_t MDB_CALL mdb_fk_get_parent_index(mdb_handle fk, char *buf, size_t buf_size, size_t *out_len);
/* *out_strict: 1 = strict, 0 = non-strict. Since API version 4. */
MDB_API int32_t MDB_CALL mdb_fk_get_strict_match(mdb_handle fk, int32_t *out_strict);
MDB_API int32_t MDB_CALL mdb_fk_set_strict_match(mdb_handle fk, int32_t strict);

/* ---------------------------------------------------------------------------
 * String lists (returned by the *_names and index_info functions).
 * Close with mdb_close when done.
 * ------------------------------------------------------------------------- */

MDB_API int32_t MDB_CALL mdb_strlist_count(mdb_handle list, int32_t *out_count);
MDB_API int32_t MDB_CALL mdb_strlist_get(mdb_handle list, int32_t index,
                                         char *buf, size_t buf_size, size_t *out_len);

#ifdef __cplusplus
}
#endif

#endif /* MEMDB2_H */
