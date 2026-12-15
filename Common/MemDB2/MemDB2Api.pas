unit MemDB2Api;
{
Copyright © 2020 Martin Harvey <martin_c_harvey@hotmail.com>

Permission is hereby granted, free of charge, to any person obtaining a copy of
this software and associated documentation files (the "Software"), to deal in
the Software without restriction, including without limitation the rights to
use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies
of the Software, and to permit persons to whom the Software is furnished to do
so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
IN THE SOFTWARE.

}

{ Unit containing most of the user API for MemDB.
  Basic DB and transaction setup accessible via the MemDB unit }

interface

uses
  MemDB2Buffered, MemDb2Misc, MemDb2Streamable, MemDB2Indexing, Classes,
  IndexedStore, MemDB2BufBase, Reffed
{$IFDEF USE_TRACKABLES}
  , Trackables
{$ENDIF}
  ;

type
  TMemDBDatabase = class;
  TMemDBTable = class;
  TMemDBForeignKey = class;

  //API objects.
  //These hold per-transaction state for users as well
  //as permissions checking.

  //Database level operations.
  TMemAPIDBTopLevel = class(TMemDBTransactedAPI)
  protected
    function GetInterfacedObject: TMemDBDatabase;
    property DB: TMemDBDatabase read GetInterfacedObject;
  end;

{$IFDEF USE_TRACKABLES}
  TMemDBAPICallbackInt = class(TTrackable)
{$ELSE}
  TMemDBAPICallbackInt = class
{$ENDIF}
  public
    //Although DB err flag used async by journal,
    //also use it synchronously, so that inconsistencies between
    //written to journal / commited to memory can be caught immediately.
    procedure CheckDBErrFlagSynchronous; virtual; abstract;
    procedure SetDBErrFlag(Msg: string); virtual; abstract;
    procedure JournalTxion(T: TReffed); virtual; abstract;
  end;

  TMemAPIDatabaseInternal = class(TMemAPIDBTopLevel)
  protected
    FCallbackInt: TMemDBAPICallbackInt;
  public
    procedure SetCallbackInterface(CBI: TMemDBAPICallbackInt);
    destructor Destroy; override;
    procedure TransactionStartCycle;
    //Really don't call any of these functions if you're an end user.
    procedure JournalReplayCycle(JournalEntry: TStream; const ReplayDets: TMemDBJournalReplayDetails);
    procedure UserCommitCycle(const Compat: TMemDBCompatOptions);
    procedure UserRollbackCycle(LowMemory: boolean);
  end;

  TMemAPIDatabase = class(TMemAPIDBTopLevel)
  public
    procedure CreateTable(Name: string);
    procedure CreateForeignKey(Name: string);
    function GetAPIObjectFromEntity(Name: string; API: TMemDBAPIId; RaiseIfNoApiOrEntity: boolean = false): TMemDBTransactedAPI;
    procedure RenameTableOrKey(OldName, NewName: string);
    procedure DeleteTableOrKey(Name: string);
    function GetEntityNames: TStringList;
  end;

  TMemAPITable = class(TMemDBTransactedAPI)
  protected
    //Sorry, checks for data and layout changes in separate places.
    procedure CheckNoDataChanges;

    function GetInterfacedObject: TMemDBTable;
    property Table: TMemDBTable read GetInterfacedObject;
  end;

  TMemAPITableMetadata = class(TMemAPITable)
  public
    procedure CreateField(Name: string; FieldType: TMDBFieldType);
    procedure DeleteField(Name: string);
    procedure RenameField(OldName: string; NewName: string);
    function FieldInfo(Name: string; var FieldType: TMDBFieldType): boolean;
    function GetFieldNames: TStringList;

    procedure CreateIndex(Name: string;
                          IndexedField: string;
                          IndexAttrs: TMDbIndexAttrs);
    procedure CreateMultiFieldIndex(Name: string;
                          IndexedFields: TMDBFieldNames;
                          IndexAttrs: TMDbIndexAttrs);
    procedure DeleteIndex(Name: string);
    procedure RenameIndex(OldName: string; NewName: string);
    function IndexInfo(Name: string;
                       var IndexedFields: TMDBFieldNames;
                       var IndexAttrs: TMDBIndexAttrs): boolean;
    function GetIndexNames: TStringList;
  end;

  TMemAPITidLocalHinted = class(TMemAPITable)
  protected
    FTidLocalHint: TTidLocal;
  end;

  TMemAPITableData = class(TMemAPITidLocalHinted)
  private
    FCursor: TMemDBCursor;
    FAdding: boolean;
    FFieldList: TMemStreamableList;
    FFieldListDirty: boolean;
  protected
    procedure DiscardInternal;
  public
    constructor Create;
    destructor Destroy ;override;

    //Use as "First/Next (poss by index)"
    //WARNING: with no index name, isolation >= snapshot iterates an internal
    //index, so rows are not visited in the order they were written.
    //Isolation < snapshot uses original row order, but an asynchronous
    //checkpoint permanently rewrites it to the same (by RowID) order.
    function Locate(Pos: TMemAPIPosition; IdxName: string = ''): boolean;

    function FindByIndex(IdxName: string;
                          const Data: TMemDbFieldDataRec): boolean;
    function FindByMultiFieldIndex(IdxName: string;
                          const DataRecs: TMemDbFieldDataRecs): boolean;

    //Inexact match - when you want to find something close to
    //the record, and you're happy to do next/prev by index to get there.
    function FindNearByIndex(IdxName: string;
                          const Data: TMemDbFieldDataRec): boolean;
    function FindNearByMultiFieldIndex(IdxName: string;
                          const DataRecs: TMemDbFieldDataRecs): boolean;

    //FindEdgeByIndex lets you find first/last entries with a given value.
    // With GetNext / GetPrevious
    //(i.e. "SELECT * FROM WHERE 'key_field' = ).

    function FindEdgeByIndex(Pos: TMemAPIPosition; IdxName: string;
                              const Data: TMemDbFieldDataRec): boolean;
    function FindEdgeByMultiFieldIndex(Pos: TMemAPIPosition; IdxName: string;
                              const DataRecs: TMemDbFieldDataRecs): boolean;
    procedure Append;
    procedure ReadField(FieldName: string;
                        var Data: TMemDbFieldDataRec);
    procedure WriteField(FieldName: string;
                         const Data: TMemDbFieldDataRec);
    procedure Post;
    procedure Discard;

    //Row deletion.
    //Optionally autoincrements on the most recent index/container you
    //were iterating through.
    procedure Delete(AutoInc: boolean = true);
    function RowSelected: boolean;
  end;

  //Foreign key operations.
  TMemAPIForeignKey = class(TMemDBTransactedAPI)
  protected
    function GetInterfacedObject: TMemDBForeignKey;
    property ForeignKey: TMemDbForeignKey read GetInterfacedObject;
  public
    procedure SetReferencingChild(TableName: string;
                                  IndexName: string);
    procedure SetReferencedParent(TableName: string;
                                  IndexName: string);
    procedure GetReferencingChild(var TableName: string;
                                  var IndexName: string);
    procedure GetReferencedParent(var TableName: string;
                                  var IndexName: string);
    function GetStrictMatch: boolean;
    procedure SetStrictMatch(StrictMatch: boolean);
  end;

  //Extensions to double buffered persistent objects to perform
  //API operations. These perform consistency checking on the operations,
  //and do not maintain an per-transaction state.
  TMemDbDatabase = class(TMemDbDatabasePersistent)
  private
    FParentMemDB: TObject;
  public
    procedure Init(Parent: TObject);

    procedure API_CreateTable(T: TObject; Name: string);
    procedure API_CreateForeignKey(T: TObject; Name: string);
    procedure API_RenameTableOrKey(T: TObject; OldName, NewName: string);
    procedure API_DeleteTableOrKey(T: TObject; Name: string);
    function API_GetEntityNames(T: TObject): TStringList;
    function API_GetAPIObjectFromEntity(T: TObject; Name: string; API: TMemDBAPIId; RaiseIfNoApiOrEntity: boolean = false): TMemDBTransactedAPI;
    function HandleTransactedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI; override;
    function HandleGlobalObjRequest(Session: TObject; ID: TMemDBAPIId): TMemDBGlobalAPI; override;

    property Policies: TOptimizePolicies read FPolicies write FPolicies;
  end;

  TMemDBTable = class(TMemDbTablePersistent)
  protected

    //Unfortunately, very first touch/pin of metadata needs to be by TidLocal, so that
    //CC fields/indexes are in sync with TidLocal index roots, hence all the wrapping here.

  public
    procedure API_CreateField(T: TObject; Name: string; FieldType: TMDBFieldType);
    procedure API_DeleteField(T: TObject; Name: string);
    procedure API_RenameField(T: TObject; OldName: string; NewName: string);
    function API_FieldInfo(T: TObject; Name: string; var FieldType: TMDBFieldType): boolean;
    function API_GetFieldNames(T: TObject): TStringList;

    procedure API_CreateIndex(T: TObject;
                          Name: string;
                          IndexedFields: TMDBFieldNames;
                          IndexAttrs: TMDbIndexAttrs);
    procedure API_DeleteIndex(T: TObject; Name: string);
    procedure API_RenameIndex(T: TObject; OldName: string; NewName: string);
    function API_IndexInfo(T: TObject; Name: string;
                       var IndexedFields: TMDBFieldNames;
                       var IndexAttrs: TMDBIndexAttrs): boolean;
    function API_GetIndexNames(T: TObject): TStringList;

    function API_DataLocate(T:TObject;
                            TidLocalHint: TTidLocal;
                            Cursor: TMemDBCursor;
                            Pos: TMemAPIPosition;
                            IdxName: string): TMemDBCursor; //Returns cursor.

    function API_DataFindByIndex(T: TObject;
                                TidLocalHint: TTidLocal;
                                IdxName: string;
                                const DataRecs: TMemDbFieldDataRecs;
                                _Near: boolean): TMemDBCursor; //Returns cursor

    function API_DataFindEdgeByIndex(T:TObject;
                                     TidLocalHint: TTidLocal;
                                     IdxName: string;
                                     const DataRecs: TMemDbFieldDataRecs;
                                     Pos: TMemAPIPosition): TMemDBCursor; //Returns cursor.

    procedure API_DataReadRow(T:TObject;
                             TidLocalHint: TTidLocal;
                             Cursor: TMemDBCursor;
                             FieldList: TMemStreamableList);

    function API_DataRawFieldList(T:TObject;
                             TidLocalHint: TTidLocal;
                             Cursor: TMemDBCursor): TMemStreamableList;

    procedure API_DataInitRowForAppend(T: TObject;
                                      TidLocalHint: TTidLocal;
                                      Cursor: TMemDBCursor;
                                      FieldList: TMemStreamableList;
                                      SQLNulls: boolean);

    function API_DataRowModOrAppend(T: TObject;
                                    TidLocalHint: TTidLocal;
                                    Cursor: TMemDBCursor;
                                    FieldList: TMemStreamableList): TMemDBCursor;

    function API_DataRowDelete(T: TObject;
                               TidLocalHint: TTidLocal;
                               Cursor: TMemDBCursor;
                               AutoInc: boolean): TMemDBCursor;

    function API_DataGetFieldAbsIdx(T: TObject;
                                    TidLocalHint: TTidLocal;
                                    FieldName: string): integer;

  public
    function HandleInterfacedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;override;
  end;

  TMemDBForeignKey = class(TMemDbForeignKeyPersistent)
  protected
    function LookupTableAndIndex(T: TObject; TableName: string; IndexName: string): TMemIndexDef;
  public

    procedure API_SetReferencingChild(T: TObject;
                                      TableName: string;
                                      IndexName: string);
    procedure API_SetReferencedParent(T: TObject;
                                      TableName: string;
                                      IndexName: string);
    procedure API_GetReferencingChild(T: TObject;
                                      var TableName: string;
                                      var IndexName: string);
    procedure API_GetReferencedParent(T: TObject;
                                      var TableName: string;
                                      var IndexName: string);
    function API_GetStrictMatch(T: TObject): boolean;
    procedure API_SetStrictMatch(T: TObject; StrictMatch: boolean);
  public
    function HandleInterfacedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;override;
  end;

function MakeStream(StorageMode: TTempStorageMode): TStream;

implementation

uses
  MemDB2, SysUtils, IoUtils, BufferedFileStream, Math, NullStream,
  LockAbstractions, MemDB2SQLApi, SQL92Data;

const
  S_API_POST_OR_DISCARD_BEFORE_NAVIGATING =
    'Data at cursor locally changed. Post changes or discard before navigating around table.';
  S_API_NO_FIELDS_DUP_POST_OR_DISCARD = 'No fields in field list. Duplicate post or discard?';
  S_API_BAD_FIELD_INDEX = 'Internal API error, bad field index. (IsoLevel confusion?)';
  S_API_CANNOT_CHANGE_FIELD_TYPES_DIRECTLY =
    'Don''t change field types in data records, use metadata functions instead.';
  S_API_RENAME_OVERWRITE =
    'Can''t rename something read with "ReadComitted" isolation if it has already been renamed.';
  S_API_BLOB_SIZE_INCONSISTENT_WITH_PTR =
    'Blob data: Size must be consistent with pointer validity.';
  S_API_BLOB_SIZE_INCONSISTENT_WITH_NULL =
    'Blob data: Size must be consistent with NULL field.';
  S_API_FIND_EDGE_FIRST_OR_LAST = 'FindEdgeByIndex requires you to specify the first or last position.';
  S_API_NO_ROW_SELECTED = 'No row selected/located for read, write, or delete';
  S_API_ENTITY_NAME_CONFLICT =
    'Something already exists with that name. Perhaps commit previous renames / deletions?';
  S_API_ENTITY_NAME_NOT_FOUND = 'Couldn''t find anything with that name.';
  S_API_FIELD_NAME_CONFLICT =
    'A field already exists with that name. Perhaps commit previous renames / deletions?';
  S_API_FIELD_NAME_NOT_FOUND = 'Field name not found.';
  S_API_FIELDS_IN_INDEX_MUST_BE_DISJOINT = 'Cannot specify a field name more than once in an index.';
  S_API_INDEX_REFERENCES_FIELD = 'Cannot delete field, it is referenced by an index.';
  S_API_INDEX_NAME_NULL = 'Index name should be non-empty.';
  S_API_INDEX_NAME_CONFLICT = 'An index already exists with that name. Perhaps commit previous renames / deletions?';
  S_API_INDEX_MUST_HAVE_FIELDS = 'You must specify some fields to index on';
  S_API_INTERNAL_READING_ROW = 'Internal error reading row data.';
  S_API_INTERNAL_CHANGING_ROW = 'Internal error changing row data.';
  S_API_ROW_BAD_STRUCTURE = 'Error changing row, field layout different from table.';
  S_API_SEARCH_REQUIRES_INDEX = 'Bad index name, or index not found, comitted indices only.';
  S_API_SEARCH_INTERNAL_INDEX_NOT_ALLOWED = 'Cannot perform a find by index on the internal index.';
  S_API_SEARCH_REQURES_CORRECT_FIELD_COUNT = 'Number of data fields supplied for search must be same as number of fields indexed.';
  S_API_NO_FIELDS_IN_TABLE_AT_APPEND_TIME = 'Cannot append a record until you have added fields to the table.';
  S_API_NO_ROW_FOR_DELETE = 'You need to navigate to a row before you can delete it.';
  S_API_INDEX_FOR_FK_UNIQUE_ATTR = 'Foreign key: referenced index must have unique attribute set.';
  S_API_INDEX_FOR_FK_REFERENCED_NOT_NULL_ATTR = 'Foreign key: referenced index must have not null attribute set.';
  S_TABLE_FORMAT_CONCURRENTLY_CHANGED = 'Concurrency: Table format changed whilst iterating.';
  S_API_NO_SUCH_ENTITY = 'Getting API object: No entity by that name.';
  S_STOPPING_BEFORE_BLOB_OVERWRITE = 'User data blob with memory, but the field is not a blob. Stopping before overwrite';
  S_API_COMPATIBILITY_NOT_HANDLING_NULL = 'User data with a NULL field, but the DB is in non-NULL compatibility mode.';
  S_API_OBJECT_DELETED = 'You previously deleted this object.';

function MakeStream(StorageMode: TTempStorageMode): TStream;
var
  TmpName: string;
begin
  case StorageMode of
    tsmDisk:
    begin
      TmpName := TPath.GetTempFileName();
      try
        result := TMemDBTempCachedFileStream.Create(TmpName);
      except
        //In the low memory case, we will take extremely slow
        //stream writing on windows (but not android?) on the chin.
        on E: EOutOfMemory do
          result := TMemDBTempFileStream.Create(TmpName);
      end;
    end;
  else
    result := TMemoryStream.Create;
  end;
end;

{ TMemAPIDBTopLevel }

function TMemAPIDBTopLevel.GetInterfacedObject: TMemDBDatabase;
begin
  result := FInterfacedObject.Parent as TMemDBDatabase;
end;

{ TMemAPIDatabaseInternal}

procedure TMemAPIDatabaseInternal.SetCallbackInterface(CBI: TMemDBAPICallbackInt);
begin
  Assert(not Assigned(FCallbackInt));
  FCallbackInt := CBI;
end;

destructor TMemAPIDatabaseInternal.Destroy;
begin
  FCallbackInt := nil;
  inherited;
end;

procedure TMemAPIDatabaseInternal.TransactionStartCycle;
var
  T: TMemDBTransaction;
begin
  T := FAssociatedTransaction as TMemDBTransaction;
  Assert(Assigned(T));
  if T.Tid.Iso >= ilSerialisable then
  begin
    //Require master row list also consistent with state of index trees,
    //at point where we add table row-locks.

    //TODO, One day this will be improved with predicate locks?
    DB.CommitLock.Acquire;
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Inc(DbgUnderCommitLock);
{$ENDIF}
    try
      DB.MetaIndexLock.Acquire;
      try
        DB.StartTransaction(T.Tid, T.LocalContext);
      finally
        DB.MetaIndexLock.Release;
      end;
    finally
{$IFDEF DBG_UNDER_COMMIT_LOCK}
      Assert(DbgUnderCommitLock > 0);
      Dec(DbgUnderCommitLock);
{$ENDIF}
      DB.CommitLock.Release;
    end;
  end
  else
  begin
    //Only require meta and index snapshots consistent.
    DB.MetaIndexLock.Acquire;
    try
      DB.StartTransaction(T.Tid, T.LocalContext);
    finally
      DB.MetaIndexLock.Release;
    end;
  end;
end;

procedure TMemAPIDatabaseInternal.JournalReplayCycle(JournalEntry: TStream; const ReplayDets: TMemDBJournalReplayDetails);
var
   PseudoTid: TTransactionId;
   OptSet: TOptimizeSet;
   SizeHint: TDBSizeHint;
   Ctxt: TXTransactionLocalContext;
   TxionSizeEstimate: Int64;
   EntSnapshot, EntRegistered: TReffedList;
begin
  EntSnapshot := nil;
  EntRegistered := nil;
  FillChar(SizeHint, sizeof(SizeHint), 0);
  GetTxionSizeEstimate(JournalEntry, TxionSizeEstimate);
  OptSet := MakeOptimizationSet(DB.Policies,
                                ReplayDets.Initial,
                                not ReplayDets.Initial,
                                false,
                                SizeHint,
                                TxionSizeEstimate,
                                amWriteExclusive,
                                false);

  PseudoTid := TTransactionId.NewTransactionID(ilSerialisable); //if only writer, should be serialisable.
  Ctxt := TXTransactionLocalContext.Create;
  Ctxt.SetPtrs(@EntSnapshot, @EntRegistered);
{$IFDEF DBG_UNDER_COMMIT_LOCK}
  Inc(DbgUnderCommitLock); //We are serialised ...
{$ENDIF}
  try
    try
      DB.StartTransaction(PseudoTid, Ctxt);

      Assert(not DB.AnyChanges(PseudoTid, Ctxt));
      if ReplayDets.Initial then
        DB.FromScratch(PseudoTid, JournalEntry, OptSet, Ctxt, ReplayDets)
      else
        DB.FromJournal(PseudoTid, JournalEntry, Ctxt, ReplayDets);

      DB.Prepare(PseudoTid, OptSet, ReplayDets.Initial, ReplayDets.Compat, Ctxt);

      DB.PreCommit(PseudoTid, pcpEntitySet, OptSet, ReplayDets.Compat, Ctxt);
      DB.PreCommit(PseudoTid, pcpTables, OptSet, ReplayDets.Compat, Ctxt);
      DB.PreCommit(PseudoTid, pcpFKeys, OptSet, ReplayDets.Compat, Ctxt);
      DB.Commit(PseudoTid, ccpData, OptSet, Ctxt);
      DB.Commit(PseudoTid, ccpMetaIndex, OptSet, Ctxt);
      DB.Commit(PseudoTid, ccpCleardown, OptSet, Ctxt);
    except
      //Clear pins etc, although in this case, it's
      //a non-start for the database.
      //However, final deletion of entities should still work
      //and delete everything provided we clear the pins.
      DB.Rollback(PseudoTid, rbpIndexRollback, OptSet, Ctxt);
      DB.Rollback(PseudoTid, rbpMetaRollback, [], Ctxt);
      DB.Rollback(PseudoTid, rbpDelayedRollback, OptSet, Ctxt);
      raise;
    end;
  finally
    Ctxt.Free;
    EntSnapshot.Release;
    EntRegistered.Release;
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
    Dec(DbgUnderCommitLock);
{$ENDIF}
  end;
end;

procedure TMemAPIDatabaseInternal.UserCommitCycle(const Compat: TMemDBCompatOptions);
var
  T: TMemDBTransaction;
  SizeHint: TDBSizeHint;
  OptSet: TOptimizeSet;
  DataStream: TStream;
begin
  DataStream := nil;
  T := FAssociatedTransaction as TMemDBTransaction;
  Assert(Assigned(T));
  Assert(not Assigned(T.Changeset));

  if (T.Sync = amFlushBuffers)
    and not Assigned(T.FlushFinishedEvent) then
    T.FlushFinishedEvent := TEvent.Create(nil, true, false, '');

  try
    FillChar(SizeHint, sizeof(SizeHint), 0);
    SizeHint.ShouldUpdateLayout := true;
    DB.SizeHint(T.Tid, SizeHint, T.LocalContext);
    OptSet := MakeOptimizationSet(DB.Policies, false, false, true,
                                  SizeHint, 0, T.Mode, false);
    if T.LocalContext.FCacheList.Capacity < SizeHint.TotalIndexes then
      T.LocalContext.FCacheList.Capacity := SizeHint.TotalIndexes;

    DB.Prepare(T.Tid, OptSet,false, Compat, T.LocalContext);

    DB.CommitLock.Acquire;
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Inc(DbgUnderCommitLock);
{$ENDIF}
    try
      //Under commit lock to robustly detect journal / memory copy not in sync.
      FCallbackInt.CheckDBErrFlagSynchronous;
      try
        //Errors setting up or in pre-commit are normal.
        DataStream := MakeStream(T.Session.TempStorageMode);
        DB.ToJournal(T.Tid, DataStream, Compat, T.LocalContext);

        DB.PreCommit(T.Tid, pcpEntitySet, OptSet, Compat, T.LocalContext);
        DB.PreCommit(T.Tid, pcpTables, OptSet, Compat, T.LocalContext);
        DB.PreCommit(T.Tid, pcpFKeys, OptSet, Compat, T.LocalContext);

        try
          //Incomplete / incorrect commit err fatal.
          DB.Commit(T.Tid, ccpData, OptSet, T.LocalContext);
          DB.MetaIndexLock.Acquire;
          try
            DB.Commit(T.Tid, ccpMetaIndex, OptSet, T.LocalContext);
          finally
            DB.MetaIndexLock.Release;
          end;
          //Similarly, failure to at least write to journal must be caught;
          //otherwise out of order Txion data in queue.
          T.Changeset := DataStream;
          DataStream := nil;

          //JournalTxion Adds Ref, Releases it on exception.
          FCallbackInt.JournalTxion(T);
        except
          on E: Exception do
          begin
            //Any discrepancy between journal and memory,
            //or not clean memory commit we must set error flag.
            FCallbackInt.SetDBErrFlag(E.Message);
            raise;
          end;
        end;
      except
        on OuterE: Exception do
        begin
          //For non fatal errors in pre-commit, we must
          //rollback indices under commit lock (Index Next only has one
          //instance, and that temporary under commit lock).
          try
            DB.MetaIndexLock.Acquire;
            try
              DB.Rollback(T.Tid, rbpIndexRollback, OptSet, T.LocalContext);
            finally
              DB.MetaIndexLock.Release;
            end;
          except
            on InnerE: Exception do
            begin
              //We're already gonna re-raise one exception
              //don't re-raise a second on top / overriding,
              //keep the original error, it's probably the cause
              //of the subsequent inner failure.
              FCallbackInt.SetDBErrFlag(OuterE.Message);
            end;
          end;
          raise;
        end;
      end;
    finally
{$IFDEF DBG_UNDER_COMMIT_LOCK}
      Assert(DbgUnderCommitLock > 0);
      Dec(DbgUnderCommitLock);
{$ENDIF}
      DB.CommitLock.Release;
    end;
    //Note final cleanup outside commit lock.
    //All commit stages after pre-commit should work, else DBErrflag.
    try
      DB.Commit(T.Tid, ccpCleardown, OptSet, T.LocalContext);
    except
      on E: Exception do
      begin
        //Doesn't set err flag totally atomically or synchronously,
        //but hey, that's the best we can do.
        FCallbackInt.SetDBErrFlag(E.Message);
        raise;
      end;
    end;
    //Still have ref on Txion, clean up references we no longer use,
    //iff everything else has gone OK.
    T.CleanJournalledTransaction;
  except
    DataStream.Free;
    raise; //Rely on later rollback etc to clear pins and such.
  end;
end;

procedure TMemAPIDatabaseInternal.UserRollbackCycle(LowMemory: boolean);
var
  T: TMemDBTransaction;
  SizeHint: TDBSizeHint;
  OptSet: TOptimizeSet;
  R: TReffed;

begin
  T := FAssociatedTransaction as TMemDBTransaction;
  Assert(Assigned(T));

  FillChar(SizeHint, sizeof(SizeHint), 0);
  R := T.LocalContext.GetEntityList(Low(TMDBIsolationLevel));
  if Assigned(R) then
  begin
    DB.SizeHint(T.Tid, SizeHint, T.LocalContext);
    OptSet := MakeOptimizationSet(DB.Policies, false, false, true, SizeHint, 0, T.Mode, LowMemory);
    R.Release;
  end
  else
    OptSet := [optLowMemory];

  try
    DB.MetaIndexLock.Acquire;
    try
      DB.Rollback(T.Tid, rbpMetaRollback, OptSet, T.LocalContext);
    finally
      DB.MetaIndexLock.Release;
    end;
    //OK to rollback general double buffered outside lock:
    //we know changes won't be committed to current world-view.
    DB.Rollback(T.Tid, rbpDelayedRollback, OptSet, T.LocalContext);
  except
    on E: Exception do
      FCallbackInt.SetDBErrFlag(E.Message);
    //Swallow exception, but put DB into err state.
  end;
end;

{ TMemAPIDatabase }

procedure TMemAPIDatabase.CreateTable(Name: string);
begin
  CheckWriteTransaction;
  DB.API_CreateTable(FAssociatedTransaction, Name);
end;

procedure TMemAPIDatabase.CreateForeignKey(Name: string);
var
  FK: TMemAPIForeignKey;
begin
  CheckWriteTransaction;
  DB.API_CreateForeignKey(FAssociatedTransaction, Name);
  //If app not SQL NULL aware, set the strict match flag.
  if not FApiOpts.SQLHandleNulls then
  begin
    FK := DB.API_GetApiObjectFromEntity(FAssociatedTransaction,Name, APIForeignKey, true) as TMemAPIForeignKey;
    try
      FK.SetStrictMatch(true);
    finally
      FK.Free;
    end;
  end;
end;

procedure TMemAPIDatabase.RenameTableOrKey(OldName, NewName: string);
begin
  CheckWriteTransaction;
  DB.API_RenameTableOrKey(FAssociatedTransaction, OldName, NewName);
end;

procedure TMemAPIDatabase.DeleteTableOrKey(Name: string);
begin
  CheckWriteTransaction;
  DB.API_DeleteTableOrKey(FAssociatedTransaction, Name);
end;

function TMemAPIDatabase.GetEntityNames: TStringList;
begin
  result := DB.API_GetEntityNames(FAssociatedTransaction);
end;

function TMemAPIDatabase.GetAPIObjectFromEntity(Name: string; API: TMemDBAPIId; RaiseIfNoApiOrEntity: boolean): TMemDBTransactedAPI;
begin
  result := DB.API_GetApiObjectFromEntity(FAssociatedTransaction,Name, API, RaiseIfNoApiOrEntity);
end;

{ TMemAPITable }

function TMemAPITable.GetInterfacedObject: TMemDBTable;
begin
  result := FInterfacedObject.Parent as TMemDBTable;
end;

procedure TMemAPITable.CheckNoDataChanges;
var
  T: TMemDbTable;
  Tr: TMemDbTransaction;
begin
  T := Table;
  Tr := self.FAssociatedTransaction as TMemDBTransaction;
  if T.DataChangedForTid(Tr.Tid) then
    raise EMemDBAPIException.Create(S_TABLE_DATA_CHANGED);
end;

{ TMemAPITableMetadata }

procedure TMemAPITableMetadata.CreateField(Name: string; FieldType: TMDBFieldType);
begin
  CheckWriteTransaction;
  CheckNoDataChanges;
  Table.API_CreateField(FAssociatedTransaction, Name, FieldType);
end;

procedure TMemAPITableMetadata.DeleteField(Name: string);
begin
  CheckWriteTransaction;
  CheckNoDataChanges;
  Table.API_DeleteField(FAssociatedTransaction, Name);
end;

procedure TMemAPITableMetadata.RenameField(OldName: string; NewName: string);
begin
  CheckWriteTransaction;
  CheckNoDataChanges;
  Table.API_RenameField(FAssociatedTransaction, OldName, NewName);
end;

function TMemAPITableMetadata.FieldInfo(Name: string; var FieldType: TMDBFieldType): boolean;
begin
  result := Table.API_FieldInfo(FAssociatedTransaction, Name, FieldType)
end;

function TMemAPITableMetadata.GetFieldNames: TStringList;
begin
  result := Table.API_GetFieldNames(FAssociatedTransaction);
end;

procedure TMemAPITableMetadata.CreateIndex(Name: string;
                                           IndexedField: string;
                                           IndexAttrs: TMDbIndexAttrs);
var
  Fields: TMDBFieldNames;
begin
  SetLength(Fields,1);
  Fields[0] := IndexedField;
  CreateMultiFieldIndex(Name, Fields, IndexAttrs);
end;

procedure TMemAPITableMetadata.CreateMultiFieldIndex(Name: string;
                                                     IndexedFields: TMDBFieldNames;
                                                     IndexAttrs: TMDbIndexAttrs);
begin
  CheckWriteTransaction;
  //We have NULL checking underneath, but the user app doesn't know this.
  //Need the option for foreign key handling to work.
  if not (FApiOpts.SQLHandleNulls) then
    Include(IndexAttrs, iaNotNull);
  Table.API_CreateIndex(FAssociatedTransaction, Name, IndexedFields, IndexAttrs);
end;


procedure TMemAPITableMetadata.DeleteIndex(Name: string);
begin
  CheckWriteTransaction;
  Table.API_DeleteIndex(FAssociatedTransaction, Name);
end;

procedure TMemAPITableMetadata.RenameIndex(OldName: string; NewName: string);
begin
  CheckWriteTransaction;
  Table.API_RenameIndex(FAssociatedTransaction, OldName, NewName);
end;

function TMemAPITableMetadata.IndexInfo(Name: string;
                                        var IndexedFields: TMDBFieldNames;
                                        var IndexAttrs: TMDBIndexAttrs): boolean;
begin
  result := Table.API_IndexInfo(FAssociatedTransaction, Name, IndexedFields, IndexAttrs);
end;

function TMemAPITableMetadata.GetIndexNames: TStringList;
begin
  result := Table.API_GetIndexNames(FAssociatedTransaction);
end;


{ TMemAPITableData }

procedure TMemAPITableData.DiscardInternal;
begin
  if FFieldListDirty then
    raise EMemDBAPIException.Create(S_API_POST_OR_DISCARD_BEFORE_NAVIGATING);
  FFieldList.ReleaseAndClear;
  FAdding := false;
end;

procedure TMemAPITableData.Discard;
begin
  FFieldListDirty := false;
  DiscardInternal;
end;

constructor TMemAPITableData.Create;
begin
  inherited;
  FFieldList := TMemStreamableList.Create;
end;

destructor TMemAPITableData.Destroy;
begin
  FFieldList.Release;
  FCursor.Free;
  inherited;
end;


function TMemAPITableData.Locate(Pos: TMemAPIPosition; IdxName: string = ''): boolean;
var
  NCursor:TMemDBCursor;
begin
  DiscardInternal;
  NCursor := Table.API_DataLocate(FAssociatedTransaction, FTidLocalHint, FCursor, Pos, IdxName);
  if NCursor <> FCursor then
  begin
    FCursor.Free;
    FCursor := NCursor;
  end;
  result := Assigned(FCursor);
  if result then
    Table.API_DataReadRow(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList);
end;



function TMemAPITableData.FindByIndex(IdxName: string;
                                      const Data: TMemDbFieldDataRec): boolean;
var
  DataRecs: TMemDbFieldDataRecs;
begin
  SetLength(DataRecs,1);
  DataRecs[0] := Data;
  result := FindByMultiFieldIndex(IdxName, DataRecs);
end;

function TMemAPITableData.FindByMultiFieldIndex(IdxName: string;
                                        const DataRecs: TMemDbFieldDataRecs): boolean;
var
  NCursor:TMemDBCursor;
  i: integer;
begin
  DiscardInternal;
  if not FApiOpts.SQLHandleNulls then
    for i := 0 to Pred(Length(DataRecs)) do
      if DataRecs[i].Null then
        raise EMemDBAPIException.Create(S_API_COMPATIBILITY_NOT_HANDLING_NULL);

  NCursor := Table.API_DataFindByIndex(FAssociatedTransaction, FTidLocalHint, IdxName, DataRecs, false);
  if NCursor <> FCursor then
  begin
    FCursor.Free;
    FCursor := NCursor;
  end;
  result := Assigned(FCursor);
  if result then
    Table.API_DataReadRow(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList);
end;

function TMemAPITableData.FindNearByIndex(IdxName: string;
                                      const Data: TMemDbFieldDataRec): boolean;
var
  DataRecs: TMemDbFieldDataRecs;
begin
  SetLength(DataRecs,1);
  DataRecs[0] := Data;
  result := FindNearByMultiFieldIndex(IdxName, DataRecs);
end;

function TMemAPITableData.FindNearByMultiFieldIndex(IdxName: string;
                                        const DataRecs: TMemDbFieldDataRecs): boolean;
var
  NCursor:TMemDBCursor;
  i: integer;
begin
  DiscardInternal;
  if not FApiOpts.SQLHandleNulls then
    for i := 0 to Pred(Length(DataRecs)) do
      if DataRecs[i].Null then
        raise EMemDBAPIException.Create(S_API_COMPATIBILITY_NOT_HANDLING_NULL);

  NCursor := Table.API_DataFindByIndex(FAssociatedTransaction, FTidLocalHint, IdxName, DataRecs, true);
  if NCursor <> FCursor then
  begin
    FCursor.Free;
    FCursor := NCursor;
  end;
  result := Assigned(FCursor);
  if result then
    Table.API_DataReadRow(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList);
end;


function TMemAPITableData.FindEdgeByIndex(Pos: TMemAPIPosition; IdxName: string;
                                          const Data: TMemDbFieldDataRec): boolean;
var
  DataRecs: TMemDbFieldDataRecs;
begin
  SetLength(DataRecs,1);
  DataRecs[0] := Data;
  result := FindEdgeByMultiFieldIndex(Pos, IdxName, DataRecs);
end;

function TMemAPITableData.FindEdgeByMultiFieldIndex(Pos: TMemAPIPosition; IdxName: string;
                                            const DataRecs: TMemDbFieldDataRecs): boolean;
var
  NCursor:TMemDBCursor;
  i: integer;
begin
  DiscardInternal;
  if not FApiOpts.SQLHandleNulls then
    for i := 0 to Pred(Length(DataRecs)) do
      if DataRecs[i].Null then
        raise EMemDBAPIException.Create(S_API_COMPATIBILITY_NOT_HANDLING_NULL);

  NCursor := Table.API_DataFindEdgeByIndex(FAssociatedTransaction, FTidLocalHint,
                                           IdxName, DataRecs, Pos);
  if NCursor <> FCursor then
  begin
    FCursor.Free;
    FCursor := NCursor;
  end;
  result := Assigned(FCursor);
  if result then
    Table.API_DataReadRow(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList);
end;

procedure TMemAPITableData.Append;
begin
  CheckWriteTransaction;
  DiscardInternal;
  FCursor.Free;
  FCursor := nil;
  FAdding := true;
  Table.API_DataInitRowForAppend(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList,
    FApiOpts.SQLHandleNulls);
end;

procedure TMemAPITableData.ReadField(FieldName: string;
                    var Data: TMemDbFieldDataRec);
var
  FieldAbsIdx: integer;
  MemFieldData: TMemFieldData;
  NewSize: UInt64;
begin
  if not (Assigned(FCursor) or FAdding) then
    raise EMemDBAPIException.Create(S_API_NO_ROW_SELECTED);
  if FFieldList.Count = 0 then
    raise EMemDBAPiException.Create(S_API_NO_FIELDS_DUP_POST_OR_DISCARD);
  FieldAbsIdx := Table.API_DataGetFieldAbsIdx(FAssociatedTransaction, FTidLocalHint, FieldName);
  if (FieldAbsIdx < 0) or (FieldAbsIdx >= FFieldList.Count) then
    raise EMemDBInternalException.Create(S_API_BAD_FIELD_INDEX);
  MemFieldData := (FFieldList.Items[FieldAbsIdx] as TMemFieldData);
  if (Data.FieldType = ftBlob) and Assigned(Data.Data) and (MemFieldData.FDataRec.FieldType <> ftBlob) then
    raise EMemDBAPIException.Create(S_STOPPING_BEFORE_BLOB_OVERWRITE);
  Data.FieldType := MemFieldData.FDataRec.FieldType;
  if Data.FieldType = ftBlob then
  begin
  { Change in blob semantics here. If you give me:
    1. nil and zero size, I  will indicate size and return.
    2. nil and nonzero size, I will indicate size and return.
    2. non-nil and zero size, I will indicate copied 0 bytes.
    3. non-nil and too few bytes, I will copy only the amount you asked.
    4. non-nil and correct bytes, I will copy all.
    5. non-nil and too many bytes, I will indicate how much copied.
    N.B.
    6. Except if data field is zero, then I can potentially indicate
       zero bytes copied. Hopefully you knew how large your buffer was,
       or you're happy to free it.}
    if FApiOpts.SQLHandleNulls then
      Data.Null := MemFieldData.FDataRec.Null
    else
    begin
      Data.Null := false;
      Assert((not MemFieldData.FDataRec.Null)
        or (not Assigned(MemFieldData.FDataRec.Data)));
    end;
    if not Assigned(Data.Data) then
    begin
      Data.size := MemFieldData.FDataRec.size;
      Assert((MemFieldData.FDataRec.size <> 0)
        = Assigned(MemFieldData.FDataRec.Data));
    end
    else
    begin
      if Assigned(MemFieldData.FDataRec.Data) then
      begin
        Assert(MemFieldData.FDataRec.size <> 0);
        NewSize := Math.Min(Data.size, MemFieldData.FDataRec.size);
        Move(MemFieldData.FDataRec.Data^, Data.Data^, NewSize);
        Data.size := NewSize;
      end
      else
      begin
        Assert(MemFieldData.FDataRec.size = 0);
        Data.size := 0;
      end;
    end;
  end
  else
  begin
    if FApiOpts.SQLHandleNulls or (not MemFieldData.FDataRec.Null)then
      Data := MemFieldData.FDataRec
    else
    begin
      //Best we can do is give out zeroes instead of NULL.
      ClearUsedRec(Data);
      Data.FieldType := MemFieldData.FDataRec.FieldType;
      //Data.Null = false.
    end;
  end;
end;

procedure TMemAPITableData.WriteField(FieldName: string;
                     const Data: TMemDbFieldDataRec);
var
  FieldAbsIdx: integer;
  Field: TMemFieldData;
  NewData: pointer;
  NewSize: UInt64;
begin
  CheckWriteTransaction;
  if not (Assigned(FCursor) or FAdding) then
    raise EMemDBAPIException.Create(S_API_NO_ROW_SELECTED);
  if FFieldList.Count = 0 then
    raise EMemDBAPiException.Create(S_API_NO_FIELDS_DUP_POST_OR_DISCARD);
  FieldAbsIdx := Table.API_DataGetFieldAbsIdx(FAssociatedTransaction, FTidLocalHint, FieldName);
  if (FieldAbsIdx < 0) or (FieldAbsIdx >= FFieldList.Count) then
    raise EMemDBInternalException.Create(S_API_BAD_FIELD_INDEX);
  Field := (FFieldList.Items[FieldAbsIdx] as TMemFieldData);
  if Data.FieldType <> Field.FDataRec.FieldType then
    raise EMemDBAPIException.Create(S_API_CANNOT_CHANGE_FIELD_TYPES_DIRECTLY);

  if Data.Null and not FApiOpts.SQLHandleNulls then
    raise EMemDBAPIException.Create(S_API_COMPATIBILITY_NOT_HANDLING_NULL);

  if Data.FieldType = ftBlob then
  begin
    if Data.Null and (Data.size > 0) then
      raise EMemDBAPIException.Create(S_API_BLOB_SIZE_INCONSISTENT_WITH_NULL);
  { Change in blob semantics here. Instead of taking ownership of the memory buffer,
    I will allocate my own, and assume you're giving me new content on every write }
    if (Data.size > 0) <> Assigned(Data.Data) then
      raise EMemDBAPIException.Create(S_API_BLOB_SIZE_INCONSISTENT_WITH_PTR);
    NewData := nil;
    NewSize := 0;
    try
      if Data.size > 0 then
      begin
        GetMem(NewData, Data.size);
        Move(Data.Data^, NewData^, Data.size);
        NewSize := Data.size;
      end;
    except
      FreeMem(NewData); //Exception in alloc or copy (most likely here).
      raise;
    end;
    FreeMem(Field.FDataRec.Data);
    Field.FDataRec.Data := NewData;
    Field.FDataRec.size := NewSize;
    Field.FDataRec.Null := Data.Null;
  end
  else
  begin
    Field.FDataRec := Data;
  end;
  FFieldListDirty := true;
end;

procedure TMemAPITableData.Post;
var
  NewCursor: TMemDBCursor;
begin
  CheckWriteTransaction;
  //Do the post.
  NewCursor := Table.API_DataRowModOrAppend(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList);
  Discard;
  Assert(NewCursor <> FCursor);
  FCursor.Free;
  FCursor := NewCursor;
end;

procedure TMemAPITableData.Delete(AutoInc: boolean);
var
  NextCursor: TMemDBCursor;
begin
  CheckWriteTransaction;
  if not Assigned(FCursor) then
    raise EMemDBAPIException.Create(S_API_NO_ROW_SELECTED);

  Discard;
  NextCursor := Table.API_DataRowDelete(FAssociatedTransaction, FTidLocalHint, FCursor, AutoInc);
  Assert(NextCursor <> FCursor);
  FCursor.Free;
  FCursor := NextCursor;
  if Assigned(FCursor) then
    Table.API_DataReadRow(FAssociatedTransaction, FTidLocalHint, FCursor, FFieldList);
end;

function TMemAPITableData.RowSelected: boolean;
begin
  result := Assigned(FCursor);
end;

{ TMemAPIForeignKey }

function TMemAPIForeignKey.GetInterfacedObject: TMemDBForeignKey;
begin
  result := FInterfacedObject.Parent as TMemDBForeignKey;
end;

procedure TMemAPIForeignKey.SetReferencingChild(TableName: string;
                              IndexName: string);
begin
  CheckWriteTransaction;
  ForeignKey.API_SetReferencingChild(FAssociatedTransaction, TableName,IndexName);
end;

procedure TMemAPIForeignKey.SetReferencedParent(TableName: string;
                              IndexName: string);
begin
  CheckWriteTransaction;
  ForeignKey.API_SetReferencedParent(FAssociatedTransaction, TableName, IndexName);
end;

procedure TMemAPIForeignKey.GetReferencingChild(var TableName: string;
                              var IndexName: string);
begin
  ForeignKey.API_GetReferencingChild(FAssociatedTransaction, TableName, IndexName);
end;

procedure TMemAPIForeignKey.GetReferencedParent(var TableName: string;
                              var IndexName: string);
begin
  ForeignKey.API_GetReferencedParent(FAssociatedTransaction, TableName, IndexName);
end;

function TMemAPIForeignKey.GetStrictMatch: boolean;
begin
  result := ForeignKey.API_GetStrictMatch(FAssociatedTransaction);
end;

procedure TMemAPIForeignKey.SetStrictMatch(StrictMatch: boolean);
begin
  CheckWriteTransaction;
  ForeignKey.API_SetStrictMatch(FAssociatedTransaction, StrictMatch);
end;

//////////////////////////////////////////////////////////////////////

{ TMemDbDatabase }

procedure TMemDBDatabase.Init(Parent: TObject);
begin
  FParentMemDB := Parent;
end;

//Generally, don't try to undelete, unrename etc etc in the same transaction.
procedure TMemDBDatabase.API_CreateTable(T:TObject; Name: string);
var
  Ent: TMemDBEntity;
  NewTable: TMemDbTable;
  Tr: TMemDBTransaction;
  BS: TBufSelector;
begin
  Tr := T as TMemDBTransaction;
  BS := MakeLatestBufSelector(Tr.Tid);
  //These checks are not definitive, not until pre-commit can we be sure we're OK.
  Ent := EntitiesByName(BS, Name, pinEvolve, Tr.LocalContext, false);
  if Assigned(Ent) then
  begin
    Ent.Proxy.Release;
    raise EMemDBAPIException.Create(S_API_ENTITY_NAME_CONFLICT);
  end;
  NewTable := TMemDBTable.Create;
  NewTable.Init(Tr.Tid, self, Name, true);
  FCommitLock.Acquire;
  try
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Inc(DbgUnderCommitLock);
{$ENDIF}
    FMetaIndexLock.Acquire;
    try
      Tr.HandleNewEntityUnderDBLocks(NewTable);
    finally
      FMetaIndexLock.Release;
    end;
  finally
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
    Dec(DbgUnderCommitLock);
{$ENDIF}
    FCommitLock.Release;
  end;
  NewTable.Proxy.Release;
end;

procedure TMemDBDatabase.API_CreateForeignKey(T: TObject; Name: string);
var
  Ent: TMemDBEntity;
  NewKey: TMemDbForeignKey;
  Tr: TMemDBTransaction;
  BS: TBufSelector;
begin
  Tr := T as TMemDbTransaction;
  BS := MakeLatestBufSelector(Tr.Tid);
  //These checks are not definitive, not until pre-commit can we be sure we're OK.
  //Checking next buffers is however, definitive.
  Ent := EntitiesByName(BS, Name, pinEvolve, Tr.LocalContext, false);
  if Assigned(Ent) then
  begin
    Ent.Proxy.Release;
    raise EMemDBAPIException.Create(S_API_ENTITY_NAME_CONFLICT);
  end;
  NewKey := TMemDBForeignKey.Create;
  NewKey.Init(Tr.Tid, self, Name, true);
  FCommitLock.Acquire;
  try
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Inc(DbgUnderCommitLock);
{$ENDIF}
    FMetaIndexLock.Acquire;
    try
      Tr.HandleNewEntityUnderDBLocks(NewKey);
    finally
      FMetaIndexLock.Release;
    end;
  finally
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
    Dec(DbgUnderCommitLock);
{$ENDIF}
    FCommitLock.Release;
  end;
  NewKey.Proxy.Release;
end;

procedure TMemDBDatabase.API_RenameTableOrKey(T: TObject; OldName, NewName: string);
var
  Entity: TMemDBEntity;
  NNEntity: TMemDBEntity;
  Tr: TMemDBTransaction;
  SelLatest: TBufSelector;
  RefNext: TMemDBStreamable;
  NextM : TMemDBStreamable;
begin
  Tr := T as TMemDBTransaction;
  SelLatest := MakeLatestBufSelector(Tr.Tid);

  //These checks are not definitive, not until pre-commit can we be sure we're OK.
  //Checking next buffers is however, definitive.
  Entity := EntitiesByName(SelLatest, OldName, pinEvolve, Tr.LocalContext, false);
  if not Assigned(Entity) then
    raise EMemDbAPIException.Create(S_API_ENTITY_NAME_NOT_FOUND);

  try
    //AB sel might be current (committed), not next.
    RefNext := Entity.Metadata.GetNext(Tr.Tid);
    if Assigned(RefNext) and (RefNext is TMemDeleteSentinel) then
      raise EMemDbAPIException.Create(S_API_ENTITY_NAME_NOT_FOUND);

    //Check new name not used.
    NNEntity := EntitiesByName(SelLatest, NewName, pinEvolve, Tr.LocalContext, false);
    if Assigned(NNEntity) then
    begin
      NNEntity.Proxy.Release;
      raise EMemDBAPIException.Create(S_API_ENTITY_NAME_CONFLICT);
    end;

    //Check renaming from existing name (if changes already present).
    if AssignedNotSentinel(RefNext as TMemDbStreamable) then
    begin
      //If latest rename is not what we're renaming from, then stop.
      if (RefNext as TMemEntityMetadataItem)
        .EntityName <> OldName then
      raise EMemDBAPIException.Create(S_API_RENAME_OVERWRITE);
    end;

    Entity.Metadata.RequestChange(Tr.Tid);
    NextM := Entity.Metadata.GetNext(Tr.Tid);
    Assert((not Assigned(RefNext)) or (RefNext = NextM));
    Assert(not (NextM is TMemDeleteSentinel));
    (NextM as TMemEntityMetadataItem).EntityName := NewName;
    HandleAPITableRename(Tr.Tid, Tr.LocalContext, OldName, NewName);
  finally
    Entity.Proxy.Release;
  end;
end;

procedure TMemDBDatabase.API_DeleteTableOrKey(T: TObject; Name: string);
var
  Tr: TMemDbTransaction;
  Entity: TMemDBEntity;
  SelLatest: TBufSelector;
begin
  Tr := T as TMemDBTransaction;
  SelLatest := MakeLatestBufSelector(Tr.Tid);
  //Exists.
  Entity := EntitiesByName(SelLatest, Name, pinEvolve, Tr.LocalContext, false);
  if not Assigned(Entity) then
    raise EMemDbAPIException.Create(S_API_ENTITY_NAME_NOT_FOUND);
  try
    //Referenced by anything else?
    if Entity is TMemDbTablePersistent then
      CheckAPITableDelete(Tr.Tid, Tr.LocalContext, Name);
    Entity.Metadata.Delete(Tr.Tid);
  finally
    Entity.Proxy.Release;
  end;
end;

function TMemDBDatabase.API_GetEntityNames(T: TObject): TStringList;
var
  Tr: TMemDBTransaction;
  EList: TReffedList;
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  i: integer;
  MDReffed: TMemDBStreamable;
  MDItem: TMemEntityMetadataItem;
  tmpBufSel: TABSelType;
  CtxtLocal: TXTransactionLocalContext;

begin
  Tr := T as TMemDbTransaction;
  result := TStringList.Create;
  CtxtLocal := Tr.LocalContext;

  EList := CtxtLocal.GetEntityList(Tr.Tid.Iso);
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      MDReffed := Entity.Metadata.GetPinLatest(Tr.TId, tmpBufSel, pinEvolve);
      if AssignedNotSentinel(MDReffed as TMemDbStreamable) then
      begin
        MdItem := MDReffed as TMemEntityMetadataItem;
        result.Add(MDItem.EntityName);
      end;
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;

function TMemDBDatabase.API_GetAPIObjectFromEntity(T: TObject; Name: string; API: TMemDBAPIId; RaiseIfNoApiOrEntity: boolean): TMemDBTransactedAPI;
var
  Tr: TMemDbTransaction;
  AB: TBufSelector;
  Entity: TMemDbEntity;
begin
  Tr := T as TMemDBTransaction;
  AB := MakeLatestBufSelector(Tr.Tid);
  Entity := EntitiesByName(AB, Name, pinEvolve, Tr.LocalContext, false);
  result := nil;
  if Assigned(Entity) then
  begin
    try
      result := Entity.Interfaced.GetTransactedAPIObject(Tr, API, RaiseIfNoApiOrEntity);
      if Assigned(result) then
      begin
        if (result is TMemAPITidLocalHinted) then
        begin
          (result as TMemAPITidLocalHinted).FTidLocalHint
            := (Entity as TMemDBTablePersistent).GetOptTidLocal(Tr.Tid);
        end;
        (FParentMemDB as TMemDB).CustomiseAPIObject(result);
      end;
    finally
      Entity.Proxy.Release;
    end;
  end
  else
  begin
    if RaiseIfNoApiOrEntity then
        raise EMemDBAPIException.Create(S_API_NO_SUCH_ENTITY);
  end;
end;

function TMemDBDatabase.HandleTransactedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
begin
  result := inherited;
  if not Assigned(result) then
  begin
    if Assigned(Transaction) then
    begin
      case ID of
        APIDatabase: result := TMemAPIDatabase.Create;
      end;
    end;
  end;
end;

function TMemDBDatabase.HandleGlobalObjRequest(Session: TObject; ID: TMemDBAPIId): TMemDBGlobalAPI;
begin
  result := inherited;
  if not Assigned(result) then
  begin
    if Assigned(Session) then
    begin
      case ID of
        APISQL: result := TMemAPISQL.Create;
      end;
    end;
  end;
end;

{ TMemDBTable }

procedure TMemDBTable.API_CreateField(T: TObject; Name: string; FieldType: TMDBFieldType);
var
  tmpIdx: integer;
  NewField: TMemFieldDef;
  Sel: TBufSelector;
  Tr: TMemDBTransaction;
  TidLocal: TTidLocal;
  FieldHelper, IndexHelper: TMemDblBufListHelper;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  if Assigned(FieldByName(Sel, Name, tmpIdx, PinEvolve)) then
    raise EMemDBAPIException.Create(S_API_FIELD_NAME_CONFLICT);
  //Do data manipulation with list helper.
  TidLocal := GetMakeListHelpers(Tr.Tid, FieldHelper, IndexHelper);
  NewField := TMemFieldDef.Create;
  try
    NewField.FieldName := Name;
    NewField.FieldType := FieldType;
    tmpIdx := FieldHelper.AddNoRef(NewField);
    NewField.FieldIndex := FieldHelper.RawIndexToNdIndex(tmpIdx);
    NewField := nil;
  finally
    NewField.Release;
  end;
  TidLocal.UpdateLayout(pinEvolve);
end;

procedure TMemDBTable.API_DeleteField(T: TObject; Name: string);
var
  FieldIdx, FieldIdx2: integer;
  IndexIdx, IdxFIdx: integer;
  Field: TMemFieldDef;
  Index: TMemIndexDef;
  Sel: TBufSelector;
  Tr: TMemDBTransaction;
  TidLocal: TTidLocal;
  FieldHelper, IndexHelper: TMemDblBufListHelper;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  Field := FieldByName(Sel, Name, FieldIdx, PinEvolve);
  if not Assigned(Field) then
    raise EMemDBAPIException.Create(S_API_FIELD_NAME_NOT_FOUND);
  TidLocal := GetMakeListHelpers(Tr.Tid, FieldHelper, IndexHelper);
  //Check whether any indices reference this field.
  for IndexIdx := 0 to Pred(IndexHelper.NonDeletedCount) do
  begin
    Index := IndexHelper.NonDeletedItems[IndexIdx] as TMemIndexDef;
    for IdxFidx := 0 to Pred(Index.FieldNameCount) do
    begin
      if Index.FieldNames[IdxFIdx] = Name then
        raise EMemDBAPIException.Create(S_API_INDEX_REFERENCES_FIELD);
    end;
  end;
  //Delete field.
  FieldIdx2 := FieldHelper.RawIndexToNdIndex(FieldIdx);
  FieldHelper.Delete(FieldIdx);
  //Adjust field index for later fields (ND).
  while (FieldIdx2 < FieldHelper.NonDeletedCount) do
  begin
    Field := FieldHelper.ModifyND(FieldIdx2) as TMemFieldDef;
    Field.FieldIndex := Pred(Field.FieldIndex);
    Inc(FieldIdx2);
  end;
  TidLocal.UpdateLayout(pinEvolve);
end;

procedure TMemDBTable.API_RenameField(T: TObject; OldName: string; NewName: string);
var
  Field: TMemFieldDef;
  FieldIdx, tmpIdx: integer;
  IndexIdx, IdxFIdx: integer;
  Index: TMemIndexDef;
  Sel: TBufSelector;
  Tr: TMemDBTransaction;
  FieldHelper, IndexHelper: TMemDblBufListHelper;
  TidLocal: TTidLocal;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  Field := FieldByName(Sel, OldName, FieldIdx, PinEvolve);
  TidLocal := GetMakeListHelpers(Tr.Tid, FieldHelper, IndexHelper);
  if (not Assigned(Field)) or (FieldHelper.ChildDeleted[FieldIdx]) then
    raise EMemDBAPIException.Create(S_API_FIELD_NAME_NOT_FOUND);
  if Assigned(FieldByName(Sel, NewName, tmpIdx, PinEvolve)) then
    raise EMemDBAPIException.Create(S_API_FIELD_NAME_CONFLICT);
  if AssignedNotSentinel(Metadata.GetNext(Tr.Tid)) then
  begin
    //Check there has not been a previous conflicting rename.
    //If previously been deleted, ChildDeleted check above should fail.
    Assert (AssignedNotSentinel((Metadata.GetNext(Tr.Tid) as TMemTableMetadataItem).FieldDefs.Items[FieldIdx]));
    Field := (Metadata.GetNext(Tr.Tid) as TMemTableMetadataItem).FieldDefs.Items[FieldIdx]
      as TMemFieldDef;
    if Field.FieldName <> OldName then
      raise EMemDBAPIException.Create(S_API_RENAME_OVERWRITE);
  end;
  //Rename the field.
  Field := FieldHelper.Modify(FieldIdx) as TMemFieldDef;
  Field.FieldName := NewName;
  //See if any indexes reference the field
  //if so, update the name in them as well.
  for IndexIdx := 0 to Pred(IndexHelper.NonDeletedCount) do
  begin
    Index := IndexHelper.NonDeletedItems[IndexIdx] as TMemIndexDef;
    for IdxFIdx := 0 to Pred(Index.FieldNameCount) do
    begin
      if Index.FieldNames[IdxFIdx] = OldName then
      begin
        Index := IndexHelper.ModifyND(IndexIdx) as TMemIndexDef;
        Index.FieldNames[IdxFIdx] := Field.FieldName;
      end;
    end;
  end;
  TidLocal.UpdateLayout(pinEvolve);
end;

function TMemDBTable.API_FieldInfo(T: TObject;  Name: string; var FieldType: TMDBFieldType): boolean;
var
  Field: TMemFieldDef;
  FieldIdx: integer;
  Sel: TBufSelector;
  Tr: TMemDbTransaction;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  Field := FieldByName(Sel, Name, FieldIdx, PinEvolve);
  result := Assigned(Field);
  if result then
    FieldType := Field.FieldType;
end;

function TMemDBTable.API_GetFieldNames(T: TObject): TStringList;
var
  MetadataCopy: TMemTableMetadataItem;
  FieldDef: TMemFieldDef;
  idx: integer;
  Tr: TMemDBTransaction;
  Selected: TABSelType;
begin
  Tr := T as TMemDbTransaction;
  result := TStringList.Create;
  if AssignedNotSentinel(Metadata.GetPinLatest(Tr.Tid, Selected, pinEvolve)) then
  begin
    MetadataCopy := Metadata.GetPinLatest(Tr.Tid, Selected, pinEvolve) as TMemTableMetadataItem;
    for idx := 0 to Pred(MetadataCopy.FieldDefs.Count) do
    begin
      if AssignedNotSentinel(MetadataCopy.FieldDefs.Items[idx]) then
      begin
        FieldDef := MetadataCopy.FieldDefs.Items[idx] as TMemFieldDef;
        result.Add(FieldDef.FieldName);
      end;
    end;
  end;
end;

procedure TMemDBTable.API_CreateIndex(T: TObject; Name: string;
                      IndexedFields: TMDBFieldNames;
                      IndexAttrs: TMDbIndexAttrs);
var
  Index: TMemIndexDef;
  IndexIdx: integer;
  Fields: TMemFieldDefs;
  FieldAbsIdxs: TFieldOffsets;
  x,y: integer;
  Sel: TBufSelector;
  Tr: TMemDbTransaction;
  TidLocal: TTidLocal;
  FieldHelper, IndexHelper: TMemDblBufListHelper;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  if Length(Name) = 0 then
    raise EMemDBAPIException.Create(S_API_INDEX_NAME_NULL);
  if Assigned(IndexByName(Sel, Name, IndexIdx, PinEvolve)) then
    raise EMemDBAPIException.Create(S_API_INDEX_NAME_CONFLICT);
  if Length(IndexedFields) = 0 then
    raise EMemDbApiException.Create(S_API_INDEX_MUST_HAVE_FIELDS);
  Sel := MakeLatestBufSelector(Tr.Tid);
  Fields := FieldsByNames(Sel, IndexedFields, FieldAbsIdxs, PinEvolve);
  if Length(Fields) = 0 then
    raise EMemDBAPIException.Create(S_API_FIELD_NAME_NOT_FOUND);
  Assert(Length(Fields) = Length(IndexedFields));
  TidLocal := GetMakeListHelpers(Tr.Tid, FieldHelper, IndexHelper);
  for x := 0 to Pred(Length(IndexedFields)) do
  begin
    if (not Assigned(Fields[x])) or (FieldHelper.ChildDeleted[FieldAbsIdxs[x]]) then
      raise EMemDBAPIException.Create(S_API_FIELD_NAME_NOT_FOUND + IndexedFields[x]);
    for y := Succ(x) to Pred(Length(IndexedFields)) do
      if FieldAbsIdxs[x] = FieldAbsIdxs[y] then
        raise EMemDbAPIException.Create(S_API_FIELDS_IN_INDEX_MUST_BE_DISJOINT);
  end;
  Index := TMemIndexDef.Create;
  Index.IndexName := Name;
  Index.FieldNameCount := Length(IndexedFields);
  //FieldArray is R/O property, kinda want to keep it that way.
  for x := 0 to Pred(Length(IndexedFields)) do
    Index.FieldNames[x] := IndexedFields[x];
  Index.IndexAttrs := IndexAttrs;
  IndexIdx := IndexHelper.AddNoRef(Index);
  Assert(IndexHelper.ChildAdded[IndexIdx]);
  TidLocal.UpdateLayout(pinEvolve);
end;

procedure TMemDBTable.API_DeleteIndex(T: TObject; Name: string);
var
  MT: TMemTableMetadataItem;
  Index: TMemIndexDef;
  IndexIdx: integer;
  Tr: TMemDbTransaction;
  TidLocal: TTidLocal;
  Sel: TBufSelector;
  Selected: TABSelType;
  FieldHelper, IndexHelper: TMemDblBufListHelper;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  TidLocal := GetMakeListHelpers(Tr.Tid, FieldHelper, IndexHelper);
  Index := IndexByName(Sel, Name, IndexIdx, PinEvolve);
  if not Assigned(Index) then
    raise EMemDbAPIException.Create(S_API_INDEX_NAME_NOT_FOUND);
  Assert(AssignedNotSentinel(Metadata.GetPinLatest(Tr.Tid, Selected, pinEvolve)));
  MT := Metadata.GetPinLatest(Tr.Tid, Selected, pinEvolve) as TMemTableMetadataItem;
  ParentDB.CheckAPIIndexDelete(Tr.Tid, Tr.LocalContext,  MT.EntityName, Name);
  //Delete index.
  IndexHelper.Delete(IndexIdx);
  //Do not need to adjust anything in fields.
  TidLocal.UpdateLayout(pinEvolve);
end;

procedure TMemDBTable.API_RenameIndex(T: TObject; OldName: string; NewName: string);
var
  Index: TMemIndexDef;
  IndexIdx, tmpIdx: integer;
  Tr: TMemDbTransaction;
  Sel: TBufSelector;
  selected: TABSelType;
  TidLocal: TTidLocal;
  FieldHelper, IndexHelper: TMemDblBufListHelper;
begin
  Tr := T as TMemDBTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  Index := IndexByName(Sel, OldName, IndexIdx, PinEvolve);
  TidLocal := GetMakeListHelpers(Tr.Tid, FieldHelper, IndexHelper);
  if (not Assigned(Index)) or (IndexHelper.ChildDeleted[IndexIdx]) then
    raise EMemDBAPIException.Create(S_API_INDEX_NAME_NOT_FOUND);
  if Assigned(IndexByName(Sel, NewName, tmpIdx, PinEvolve)) then
    raise EMemDBAPIException.Create(S_API_INDEX_NAME_CONFLICT);
  if AssignedNotSentinel(Metadata.GetNext(Tr.Tid)) then
  begin
    //Check there has not been a previous conflicting rename.
    //If previously been deleted, ChildDeleted check above should fail.
    Assert(AssignedNotSentinel((Metadata.GetNext(Tr.Tid) as TMemTableMetadataItem).IndexDefs.Items[IndexIdx]));
    Index := (Metadata.GetNext(Tr.Tid) as TMemTableMetadataItem).IndexDefs.Items[IndexIdx]
      as TMemIndexDef;
    if Index.IndexName <> OldName then
      raise EMemDBAPIException.Create(S_API_RENAME_OVERWRITE);
  end;
  //Now rename the index.
  Index := IndexHelper.Modify(IndexIdx) as TMemIndexDef;
  Index.IndexName := NewName;
  Assert(AssignedNotSentinel(Metadata.GetPinLatest(Tr.Tid, selected, pinEvolve)));
  ParentDB.HandleAPIIndexRename(Tr.Tid, Tr.LocalContext,
    (Metadata.GetPinLatest(Tr.Tid, selected, pinEvolve) as TMemTableMetadataItem).EntityName,
    OldName, NewName);
  TidLocal.UpdateLayout(pinEvolve);
end;

function TMemDBTable.API_IndexInfo(T: TObject; Name: string;
                   var IndexedFields: TMDBFieldNames;
                   var IndexAttrs: TMDBIndexAttrs): boolean;
var
  Index: TMemIndexDef;
  IndexIdx: integer;
  IdxFIdx: integer;
  Tr: TMemDBTransaction;
  Sel: TBufSelector;
begin
  Tr := T as TMemDbTransaction;
  Sel := MakeLatestBufSelector(Tr.Tid);
  Index := IndexByName(Sel, Name, IndexIdx, PinEvolve);
  result := Assigned(Index);
  if result then
  begin
    SetLength(IndexedFields, Index.FieldNameCount);
    for IdxFIdx := 0 to Pred(Length(IndexedFields)) do
      IndexedFields[IdxFIdx] := Index.FieldNames[IdxFIdx];
    IndexAttrs := Index.IndexAttrs;
  end;
end;

function TMemDBTable.API_GetIndexNames(T: TObject): TStringList;
var
  selected: TABSelType;
  Tr: TMemDbTransaction;
  MetadataCopy: TMemTableMetadataItem;
  IndexDef: TMemIndexDef;
  idx: integer;
begin
  result := TStringList.Create;
  Tr := T as TMemDbTransaction;
  if AssignedNotSentinel(Metadata.GetPinLatest(Tr.Tid, selected, pinEvolve)) then
  begin
    MetadataCopy := Metadata.GetPinLatest(Tr.Tid, selected, pinEvolve) as TMemTableMetadataItem;
    for idx := 0 to Pred(MetadataCopy.IndexDefs.Count) do
    begin
      if AssignedNotSentinel(MetadataCopy.IndexDefs.Items[idx]) then
      begin
        IndexDef := MetadataCopy.IndexDefs.Items[idx] as TMemIndexDef;
        result.Add(IndexDef.IndexName);
      end;
    end;
  end;
end;

function TMemDBTable.HandleInterfacedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
begin
  result := inherited;
  if not Assigned(result) then
  begin
    if Assigned(Transaction) then
    begin
      case ID of
        APITableMetadata: result := TMemAPITableMetadata.Create;
        APITableData: result := TMemAPITableData.Create;
        APITablePtrAccess: result := TMemAPITablePtrAccess.Create;
      end;
    end;
  end;
end;

function TMemDBTable.API_DataLocate(T:TObject;
                        TidLocalHint: TTidLocal;
                        Cursor: TMemDBCursor;
                        Pos: TMemAPIPosition;
                        IdxName: string): TMemDBCursor;
var
  IRoot: TMemDBIndexGeneric;
  Idx: TMemIndexDef;
  Tr: TMemDBTransaction;
begin
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if (Length(IdxName) = 0) and (Tr.Tid.Iso < ilSnapshot) then
    IRoot := nil
  else
  begin
    //Use internal index at snapshot iso and above.
    IRoot := GetUserTidLocalIndexRoot(TidLocalHint, Idx, IdxName);
    if not Assigned(IRoot) then
      raise EMemDBAPIException.Create(S_API_SEARCH_REQUIRES_INDEX);
  end;
  result := TidLocalHint.UserMoveToRowByIndexRoot(IRoot, Cursor, Pos);
end;


function TMemDBTable.API_DataFindByIndex(T:TObject;
                            TidLocalHint: TTidLocal;
                            IdxName: string;
                            const DataRecs: TMemDbFieldDataRecs;
                            _Near: boolean): TMemDbCursor; //Returns cursor
var
  IRootGeneric: TMemDBIndexGeneric;
  IRoot: TMemDBIndex;
  Idx: TMemIndexDef;
  Tr: TMemDBTransaction;
  FieldDefs: TMemFieldDefs;
  FieldAbsIdxs: TFieldOffsets;

begin
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if Length(IdxName) = 0 then
    raise EMemDBAPIException.Create(S_API_SEARCH_REQUIRES_INDEX);

  IRootGeneric := GetUserTidLocalIndexRoot(TidLocalHint, Idx, IdxName);
  if not Assigned(IRootGeneric) then
    raise EMemDBAPIException.Create(S_API_SEARCH_REQUIRES_INDEX);

  if not (IRootGeneric is TMemDBIndex) then
    raise EMemDBInternalException.Create(S_API_SEARCH_INTERNAL_INDEX_NOT_ALLOWED);
  IRoot := IRootGeneric as TMemDBIndex;
  Assert(Assigned(Idx));

  TidLocalHint.META_CurIndexDefToFieldDefs(Idx, FieldDefs, FieldAbsIdxs);
  if Length(DataRecs)<> Length(FieldDefs) then
    raise EMemDBAPIException.Create(S_API_SEARCH_REQURES_CORRECT_FIELD_COUNT);
  //More detailed check of field format later on.
  result := TidLocalHint.UserFindRowByIndexRoot(Idx, FieldDefs, FieldAbsIdxs, IRoot, DataRecs, _Near);
end;

function TMemDBTable.API_DataFindEdgeByIndex(T: TObject;
                                             TidLocalHint: TTidLocal;
                                             IdxName: string;
                                             const DataRecs: TMemDbFieldDataRecs;
                                             Pos: TMemAPIPosition): TMemDBCursor;
var
  IRoot: TMemDBIndex;
  IRootGeneric: TMemDbIndexGeneric;
  Tr: TMemDBTransaction;
  Idx: TMemIndexDef;
  IndexFieldDefs: TMemFieldDefs;
  AllFieldDefs: TMemStreamableList;
  FieldAbsIdxs: TFieldOffsets;
  Cur,Next: TMemDBCursor;
  NextFields, ResultFields: TMemStreamableList;
  bufSel: TABSelType;
begin
  if Length(IdxName) = 0 then
    raise EMemDBAPIException.Create(S_API_SEARCH_REQUIRES_INDEX);
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);

  IRootGeneric := GetUserTidLocalIndexRoot(TidLocalHint, Idx, IdxName);
  if not Assigned(IRootGeneric) then
    raise EMemDBAPIException.Create(S_API_SEARCH_REQUIRES_INDEX);

  if not (IRootGeneric is TMemDBIndex) then
    raise EMemDBInternalException.Create(S_API_SEARCH_INTERNAL_INDEX_NOT_ALLOWED);
  IRoot := IRootGeneric as TMemDBIndex;
  Assert(Assigned(Idx));

  if not (Pos in [ptFirst, ptLast]) then
    raise EMemDBAPIException.Create(S_API_FIND_EDGE_FIRST_OR_LAST);
  TidLocalHint.META_CurIndexDefToFieldDefs(Idx, IndexFieldDefs, FieldAbsIdxs);
  AllFieldDefs := TidLocalHint.META_CurFieldDefList;

  if Length(DataRecs) <> Length(IndexFieldDefs) then
    raise EMemDBAPIException.Create(S_API_SEARCH_REQURES_CORRECT_FIELD_COUNT);
  //More detailed check of field format later on.
  Cur := TidLocalHint.UserFindRowByIndexRoot(Idx, IndexFieldDefs, FieldAbsIdxs, IRoot, DataRecs, false);
  Next := nil;
  result := nil;
  try
    if Assigned(Cur) then
    begin
      case Pos of
        ptFirst: Pos := ptPrevious;
        ptLast: Pos := ptNext;
      else
        Assert(false);
      end;
      Next := nil;
      repeat
        if Assigned(Next) then
        begin
          Cur.Free;
          Cur := Next;
          Next := nil;
        end;

        Next := TidLocalHint.UserMoveToRowByIndexRoot(IRoot, Cur, Pos);
        if Assigned(Next) then
        begin
          //Isolation be damned, it's gonna break.
          if not Cur.Row.CheckFormatAgainstMetaDefs(Tr.Tid, abLatest, AllFieldDefs, pinEvolve) then
            raise EMemDBConcurrencyException.Create(S_TABLE_FORMAT_CONCURRENTLY_CHANGED);
            //Might get raised if buggy format, but normally only concurrency.
          ResultFields := Cur.Row.GetPinLatest(Tr.Tid, bufSel, pinEvolve) as TMemStreamableList;

          //Isolation be damned, it's gonna break.
          if not Next.Row.CheckFormatAgainstMetaDefs(Tr.Tid, abLatest, AllFieldDefs, pinEvolve) then
            raise EMemDBConcurrencyException.Create(S_TABLE_FORMAT_CONCURRENTLY_CHANGED);
            //Might get raised if buggy format, but normally only concurrency.
          NextFields := Next.Row.GetPinLatest(Tr.Tid, bufSel, pinEvolve) as TMemStreamableList;

          if not SameLayoutFieldsSame(NextFields, ResultFields, FieldAbsIdxs) then
          begin
            Next.Free;
            Next := nil
          end;
        end;
      until not Assigned(Next);
      //Cur was found walking outward to the edge. Set the iteration direction
      //back inward, so Locate(ptNext/ptPrevious) and Delete(AutoInc) from the
      //edge continue through the matching rows, not out of them.
      if Pos = ptPrevious then
        Cur.SetIterInc(ptNext)
      else
        Cur.SetIterInc(ptPrevious);
      result := Cur;
      Cur := nil;
    end
  finally
    Cur.Free;
    Next.Free;
  end;
end;

procedure TMemDBTable.API_DataReadRow(T:TObject;
                         TidLocalHint: TTidLocal;
                         Cursor: TMemDBCursor;
                         FieldList: TMemStreamableList);
var
  RowFields: TMemStreamableList;
  AllFieldDefs: TMemStreamableList;
  Tr:  TMemDbTransaction;
  bufSel: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if not (Assigned(Cursor) and Assigned(FieldList)) then
    raise EMemDBInternalException.Create(S_API_INTERNAL_READING_ROW);
  FieldList.ReleaseAndClear;
  AllFieldDefs := TidLocalHint.META_CurFieldDefList;

  if not Cursor.Row.CheckFormatAgainstMetaDefs(Tr.Tid, abLatest, AllFieldDefs, pinEvolve) then
    raise EMemDBConcurrencyException.Create(S_TABLE_FORMAT_CONCURRENTLY_CHANGED);
    //Might get raised if buggy format, but normally only concurrency.

  RowFields := Cursor.Row.GetPinLatest(Tr.Tid, bufSel, pinEvolve) as TMemStreamableList;
  FieldList.DeepAssign(RowFields);
end;

function TMemDBTable.API_DataRawFieldList(T:TObject;
                         TidLocalHint: TTidLocal;
                         Cursor: TMemDBCursor): TMemStreamableList;
var
  Tr: TMemDbTransaction;
  AllFieldDefs: TMemStreamableList;
  bufSel: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if not Assigned(Cursor) then
    raise EMemDBInternalException.Create(S_API_INTERNAL_READING_ROW);
  AllFieldDefs := TidLocalHint.META_CurFieldDefList;

  if not Cursor.Row.CheckFormatAgainstMetaDefs(Tr.Tid, abLatest, AllFieldDefs, pinEvolve) then
    raise EMemDBConcurrencyException.Create(S_TABLE_FORMAT_CONCURRENTLY_CHANGED);
    //Might get raised if buggy format, but normally only concurrency.
  result := Cursor.Row.GetPinLatest(Tr.Tid, bufSel, pinEvolve) as TMemStreamableList;
  //Leave caller to add-ref as required.
end;

procedure TMemDBTable.API_DataInitRowForAppend(T: TObject;
                                  TidLocalHint: TTidLocal;
                                  Cursor: TMemDBCursor;
                                  FieldList: TMemStreamableList;
                                  SQLNulls: boolean);
var
  AllFieldDefs: TMemStreamableList;
  MField: TMemFieldDef;
  MData: TMemFieldData;
  Idx: Integer;
  Tr: TMemDBTransaction;
begin
  Tr := T as TMemDbTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if TidLocalHint.LayoutChangeRequired then
    raise EMemDBAPIException.Create(S_FIELD_LAYOUT_CHANGED);

  //Create field list here based on existing metadata.
  if Assigned(Cursor) or (not Assigned(FieldList)) then
    raise EMemDBInternalException.Create(S_API_INTERNAL_READING_ROW);

  FieldList.ReleaseAndClear;

  AllFieldDefs := TidLocalHint.META_CurFieldDefList;
  if AllFieldDefs.Count = 0 then
    raise EMemDBAPIException.Create(S_API_NO_FIELDS_IN_TABLE_AT_APPEND_TIME);

  for Idx := 0 to Pred(AllFieldDefs.Count) do
  begin
    MField := AllFieldDefs.Items[idx] as TMemFieldDef;
    MData := TMemFieldData.Create;
    MData.FDataRec.FieldType := MField.FieldType;
    MData.FDataRec.Null := SQLNulls;
    Assert(MField.FieldIndex = Idx); //No ND.
    FieldList.AddNoRef(MData);
  end;
end;


function TMemDBTable.API_DataRowModOrAppend(T: TObject;
                                TidLocalHint: TTidLocal;
                                Cursor: TMemDBCursor;
                                FieldList: TMemStreamableList): TMemDBCursor;
var
  AllFieldDefs: TMemStreamableList;
  MField: TMemFieldDef;
  MData: TMemFieldData;
  Idx: Integer;
  Tr: TMemDBTransaction;
begin
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if TidLocalHint.LayoutChangeRequired then
    raise EMemDBAPIException.Create(S_FIELD_LAYOUT_CHANGED);

  //We will validate new data format here, against existing metadata.
  if not Assigned(FieldList) then
    raise EMemDBInternalException.Create(S_API_INTERNAL_CHANGING_ROW);
  AllFieldDefs := TidLocalHint.META_CurFieldDefList;
  if FieldList.Count <> AllFieldDefs.Count then
    raise EMemDBInternalException.Create(S_API_ROW_BAD_STRUCTURE);
  for Idx := 0 to Pred(AllFieldDefs.Count) do
  begin
    MField := AllFieldDefs.Items[idx] as TMemFieldDef;
    MData := FieldList.Items[idx] as TMemFieldData;
    if MField.FieldType <> MData.FDataRec.FieldType then
      raise EMemDBInternalException.Create(S_API_ROW_BAD_STRUCTURE);
  end;
  //If we write row data that disagrees with a format change then
  //either a) CheckChangedRowStructure will barf, or
  // b) Write-after-write conflict detection will catch the error.
  // We'll check it against the Cur metadata in the TidLocal row write.
  result := TidLocalHint.UserWriteRowData(Cursor, FieldList);
end;

function TMemDBTable.API_DataRowDelete(T: TObject;
                                        TidLocalHint: TTidLocal;
                                        Cursor: TMemDBCursor;
                                        AutoInc: boolean): TMemDBCursor;
var
  Tr: TMemDBTransaction;
begin
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  if TidLocalHint.LayoutChangeRequired then
    raise EMemDBAPIException.Create(S_FIELD_LAYOUT_CHANGED);
  if not Assigned(Cursor) then
    raise EMemDBAPIException.Create(S_API_NO_ROW_FOR_DELETE);
  result := TidLocalHint.UserDeleteRow(Cursor, AutoInc);
end;

function TMemDBTable.API_DataGetFieldAbsIdx(T: TObject;
                                            TidLocalHint: TTidLocal;
                                            FieldName: string): integer;
var
  FDef: TMemFieldDef;
  Tr: TMemDBTransaction;
begin
  //Always look in current metadata copy: Field layout doesn't change until
  //the next commit.
  Tr := T as TMemDBTransaction;
  Assert(Tr.Tid = TidLocalHint.Tid);
  FDef := TidLocalHint.META_FieldByName(abCurrent, FieldName, result, PinEvolve);
  if not Assigned(FDef) then
    raise EMemDBAPIException.Create(S_API_FIELD_NAME_NOT_FOUND);
end;

{ TMemDBForeignKey}

function TMemDBForeignKey.HandleInterfacedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
begin
  result := inherited;
  if not Assigned(result) then
  begin
    if Assigned(Transaction) then
    begin
      case ID of
        APIForeignKey: result := TMemAPIForeignKey.Create;
      end;
    end;
  end;
end;

function TMemDBForeignKey.LookupTableAndIndex(T: TObject; TableName: string; IndexName: string): TMemIndexDef;
var
  Entity: TMemDBEntity;
  Table: TMemDBTablePersistent;
  tmpIdx: Integer;
  SelLatest: TBufSelector;
  Tr: TMemDBTransaction;
begin
  Tr := T as TMemDBTransaction;
  SelLatest := MakeLatestBufSelector(Tr.Tid);
  result := nil;
  with ParentDB do
  begin
    //Latest entities, this checks specified params are valid.
    Entity := EntitiesByName(SelLatest, TableName, pinEvolve, Tr.LocalContext, false);
    try
      if not (Assigned(Entity) and (Entity is TMemDBTablePersistent)) then
        raise EMemDBAPIException.Create(S_API_ENTITY_NAME_NOT_FOUND);
      Table := Entity as TMemDBTablePersistent;
      result := Table.IndexByName(SelLatest, IndexName, tmpIdx, PinEvolve);
      if not Assigned(result) then
        raise EMemDBAPIException.Create(S_API_INDEX_NAME_NOT_FOUND);
    finally
      if Assigned(Entity) then
        Entity.Proxy.Release;
    end;
  end;
end;

procedure TMemDBForeignKey.API_SetReferencingChild(T: TObject;
                                                   TableName: string;
                                                   IndexName: string);
var
  M: TMemDBForeignKeyMetadata;
  MI: TMemForeignKeyMetadataItem;
  Tr: TMemDBTransaction;
  P: TMemDBStreamable;
  selType: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  LookupTableAndIndex(T, TableName, IndexName);
  //Referencing field/index does not need to be unique / not null.
  //Referenced field/index does.
  M := Metadata as TMemDBForeignKeyMetadata;
  M.RequestChange(Tr.Tid);
  P := M.GetPinLatest(Tr.Tid, selType, pinEvolve);
  Assert(AssignedNotSentinel(P)); //TODO - This can happen, no?
  MI := P as TMemForeignKeyMetadataItem;
  MI.TableReferer := TableName;
  MI.IndexReferer := IndexName;
  //Do not need to re-gen any internal structures.
end;

procedure TMemDBForeignKey.API_SetReferencedParent(T: TObject; TableName: string;
                                  IndexName: string);
var
  IdxDef: TMemIndexDef;
  M: TMemDBForeignKeyMetadata;
  G: TMemDBStreamable;
  MI: TMemForeignKeyMetadataItem;
  Tr: TMemDBTransaction;
  selType: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  IdxDef := LookupTableAndIndex(T, TableName, IndexName);
  //Referencing field/index does not need to be unique.
  //Referenced field/index does.
  if not (iaUnique in IdxDef.IndexAttrs) then
    raise EMemDbAPIException.Create(S_API_INDEX_FOR_FK_UNIQUE_ATTR);
  if not (iaNotNull in IdxDef.IndexAttrs) then
    raise EMemDbAPIException.Create(S_API_INDEX_FOR_FK_REFERENCED_NOT_NULL_ATTR);
  M := Metadata as TMemDBForeignKeyMetadata;
  M.RequestChange(Tr.Tid);
  G := M.GetPinLatest(TR.Tid, selType, pinEvolve);
  Assert(AssignedNotSentinel(G));
  MI := G as TMemForeignKeyMetadataItem;
  MI.TableReferred := TableName;
  MI.IndexReferred := IndexName;
  //Do not need to re-gen any internal structures.
end;

function TMemDBForeignKey.API_GetStrictMatch(T: TObject): boolean;
var
  Tr: TMemDbTransaction;
  M: TMemDBForeignKeyMetadata;
  MI: TMemForeignKeyMetadataItem;
  G: TMemDBStreamable;
  selType: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  M := Metadata as TMemDBForeignKeyMetadata;
  G := M.GetPinLatest(Tr.Tid, selType, pinEvolve);
  if AssignedNotSentinel(G) then
  begin
    MI := G as TMemForeignKeyMetadataItem;
    result := MI.StrictMatch;
  end
  else
    raise EMemDBAPIException.Create(S_API_OBJECT_DELETED);
end;

procedure TMemDBForeignKey.API_SetStrictMatch(T: TObject; StrictMatch: boolean);
var
  Tr: TMemDBTransaction;
  M: TMemDBForeignKeyMetadata;
  MI: TMemForeignKeyMetadataItem;
  G: TMemDBStreamable;
  selType: TAbSelType;
begin
  Tr := T as TMemDBTransaction;
  M := Metadata as TMemDBForeignKeyMetadata;
  M.RequestChange(Tr.Tid);
  G := M.GetPinLatest(TR.Tid, selType, pinEvolve);
  Assert(AssignedNotSentinel(G));
  MI := G as TMemForeignKeyMetadataItem;
  MI.StrictMatch := StrictMatch;
end;

procedure TMemDBForeignKey.API_GetReferencingChild(T: TObject;
                                  var TableName: string;
                                  var IndexName: string);
var
  M: TMemDBForeignKeyMetadata;
  MI: TMemForeignKeyMetadataItem;
  Tr: TMemDBTransaction;
  G: TMemDBStreamable;
  bufSel: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  SetLength(TableName, 0);
  SetLength(IndexName, 0);
  M := Metadata as TMemDBForeignKeyMetadata;
  G := M.GetPinLatest(Tr.Tid, bufSel, pinEvolve);
  if AssignedNotSentinel(G) then
  begin
    MI := G as TMemForeignKeyMetadataItem;
    TableName := MI.TableReferer;
    IndexName := MI.IndexReferer;
  end
  else
    raise EMemDBAPIException.Create(S_API_OBJECT_DELETED);
end;

procedure TMemDBForeignKey.API_GetReferencedParent(T: TObject;
                                  var TableName: string;
                                  var IndexName: string);
var
  M: TMemDBForeignKeyMetadata;
  MI: TMemForeignKeyMetadataItem;
  Tr: TMemDBTransaction;
  G: TMemDBStreamable;
  bufSel: TABSelType;
begin
  Tr := T as TMemDBTransaction;
  SetLength(TableName, 0);
  SetLength(IndexName, 0);
  M := Metadata as TMemDBForeignKeyMetadata;
  G := M.GetPinLatest(Tr.Tid, bufSel, pinEvolve);
  if AssignedNotSentinel(G) then
  begin
    MI := G as TMemForeignKeyMetadataItem;
    TableName := MI.TableReferred;
    IndexName := MI.IndexReferred;
  end
  else
    raise EMemDBAPIException.Create(S_API_OBJECT_DELETED);
end;

end.
