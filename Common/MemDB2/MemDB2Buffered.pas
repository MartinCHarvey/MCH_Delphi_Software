unit MemDB2Buffered;
{

Copyright © 2026 Martin Harvey <martin_c_harvey@hotmail.com>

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

{
  In memory database.

  Also main logic for table and DB handling, ACID evolution.
}

interface

uses
{$IFDEF USE_TRACKABLES}
  Trackables,
{$ENDIF}
  IndexedStore, MemDB2Streamable, Classes, MemDB2Misc, DLList, LockAbstractions,
  TinyLock, MemDB2BufBase, MemDB2Indexing, Reffed, LSLCache;

type
  TMemDBAPIInterfacedObject = class;

{$IFDEF USE_TRACKABLES}
  TMemDBBaseAPI = class(TTrackable)
{$ELSE}
  TMemDBBaseAPI = class
{$ENDIF}
  protected
    FApiOpts: TMemDBCompatOptions;
    FInterfacedObject: TMemDBAPIInterfacedObject;
    function GetApiObject(ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBBaseAPI; virtual; abstract;
  public
    procedure SetCompatOptions(const Opts: TMemDBCompatOptions); virtual;
    property CompatOptions: TMemDBCompatOptions read FApiOpts;
  end;

  TMemDBGlobalAPI = class(TMemDBBaseAPI)
  protected
    FAssociatedSession: TObject;
  public
    function GetApiObject(ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBBaseAPI; override;
    destructor Destroy; override;
    property AssociatedSession: TObject read FAssociatedSession;
  end;

  TMemDBTransactedAPI = class(TMemDBBaseAPI)
  protected
    FAssociatedTransaction: TObject;
    //Yes, you can attempt all write operations as write-shared...
    procedure CheckWriteTransaction;
    //These do not handle persistence of interfaced obj during the acquire.
    //Suggest you get an entity list, and hold on to it, until you have
    //the requested interface.
    function GetApiObject(ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBBaseAPI; override;
  public
    destructor Destroy; override;
  end;

  //TODO - Put this in for compatibility.
  //TMemDBAPI = TMemDBTransactedAPI deprecated;

  TGlobalAPIObjectRequest = function(Session: TObject; ID: TMemDBAPIId): TMemDBGlobalAPI of object;
  TTransactedAPIObjectRequest = function(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI of object;

{$IFDEF USE_TRACKABLES}
  TMemDBAPIInterfacedObject = class(TTrackable)
{$ELSE}
  TMemDBAPIInterfacedObject = class
{$ENDIF}
  protected
    FParent: TObject;
    FAPIObjects: TList;
    FAPIListLock: TCriticalSection;
    FTransactedAPIObjectRequest: TTransactedAPIObjectRequest;
    FGlobalAPIOBjectRequest: TGlobalAPIObjectRequest;
    //Locking might be needed if multiple reader threads
    //use state shared in the same API objects.

    FOnAddRefForApi: TNotifyEvent;
    FOnReleaseForApi: TNotifyEvent;
    procedure DoAddRefForApi;
    procedure DoReleaseForApi;
    function DoTransactedAPIObjectRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
    function DoGlobalAPIObjectRequest(Session: TObject; ID: TMemDBAPIID): TMemDBGlobalAPI;

    procedure PutGlobalAPIObject(API: TMemDbGlobalAPI);
    procedure PutTransactedAPIObject(API:TMemDBTransactedAPI);
  public
    function GetTransactedAPIObject(Transaction: TObject; ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBTransactedAPI;
    function GetGlobalAPIObject(Session: TObject; ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBGlobalAPI;
    constructor Create;
    destructor Destroy; override;
    property Parent: TObject read FParent;
  end;

  TMemDBTablePersistent = class;
  TTidLocal = class;

  TMemDbRowProxy = class(TReffedProxy)
  end;

{$IFDEF USE_STRIPED_LOCK}
  TMemDBRow = class(TMemDbMultiBufferedStriped)
{$ELSE}
  TMemDBRow = class(TMemDBMultiBufferedTiny)
{$ENDIF}
  private
    FRowID: TGUID;
    FTable: TMemDBTablePersistent;
    FProxy: TMemDBRowProxy;
    FMasterRec: TItemRec;
  protected
    procedure DCPHandle(const Update: TReferenceUpdate); override;
    procedure CPTidHandle(const Update: TTidUpdate); override;
    procedure MakeCandidateIPins(Index: TMemDbIndexGeneric; var List: TList);
  public
    constructor Create;
    procedure Init(Table: TMemDBTablePersistent; const Guid:TGuid);

    //This function checks formats enough so algorithms don't die, but
    //is not the final concurrency check (which is done via Tid comparison).

    function CheckFormatAgainstMeta(const Tid: TTransactionId; AB: TAbSelType; MD: TMemTableMetadataItem; PinReason: TPinReason): boolean;
    class function StaticCheckFormatAgainstMeta(Data: TMemDBStreamable; MD: TMemTableMetadataItem): boolean;
    function CheckFormatAgainstMetaDefs(const Tid: TTransactionId; AB: TAbSelType; MetaFieldDefs: TMemStreamableList; PinReason: TPinReason): boolean;
    class function StaticCheckFormatAgainstMetaDefs(Data: TMemDBStreamable; MetaFieldDefs: TMemStreamableList): boolean;

    procedure ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);override;
    procedure ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);override;
    procedure FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);override;
    procedure FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);override;

    procedure RemoveFromLocalIndex(TidLocal: TTidLocal; Index: TMemDbIndexGeneric; var ListTmp: TList);
    procedure RemoveFromLocalIndices(TidLocal: TTidLocal);
    procedure AddToLocalIndices(TidLocal: TTidLocal);

    property RowId:TGUID read FRowId write FRowId;
  end;

  TMemDBEntity = class;

  TMemDBEntityMetadata = class(TMemDBMultiBufferedCrit)
  private
    FEntity: TMemDBEntity;
  protected
  public
    constructor Create;
    procedure Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean); virtual;
    procedure DCPHandle(const Update: TReferenceUpdate); override;
  end;

  //Internal maintenance operations at this level.
  TMemDBTableMetadata = class(TMemDBEntityMetadata)
  private
    //A/B buffer holds TMemTableMetadataItem
    procedure CheckABListChanges(const Tid: TTransactionId);
  protected
    procedure InvalidateCachedCur(const Tid: TTransactionId); override;
    procedure InvalidateCachedNxtTid(const Tid: TTransactionId); override;
  public
    procedure PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean); override;
  end;

  TMemDBFKRefType = (fkTable, fkIndex);

  TMemDBForeignKeyMetadata = class(TMemDBEntityMetadata)
  protected
    //A/B buffer holds TMemForeignKeyMetadataItem
    function GetReferer(RT: TMemDBFKRefType; const AB: TBufSelector; Reason: TPinReason):string;
    function GetReferred(RT: TMemDBFKRefType; const AB: TBufSelector; Reason: TPinReason):string;
    procedure ConsistencyCheck(const Tid: TTransactionId);
  public

    property Referer[RT: TMemDBFKRefType; const AB: TBufSelector; Reason: TPinReason]: string read GetReferer;
    property Referred[RT: TMemDBFKRefType; const AB: TBufSelector; Reason: TPinReason]: string read GetReferred;

    procedure SetReferer(const Tid: TTransactionId; RT: TMemDBFKRefType; Referer: string);
    procedure SetReferred(const Tid: TTransactionId; RT: TMemDBFKRefType; Referred: string);

    procedure Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean); override;
  end;

  //TMemDBDatabaseMetadata - not yet.

  TMemDBDatabasePersistent = class;
  TMemDBEntityProxy = class;

  TMemDBEntity = class(TMemDBJournalCreator)
  private
    FParentDB: TMemDBDatabasePersistent;
    FProxy: TMemDBEntityProxy;
    FInterfaced: TMemDBAPIInterfacedObject;
    FFastTeardown: boolean;
  protected
    FMetadata: TMemDBEntityMetadata;
    function HandleInterfacedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI; virtual;
    procedure HandleAddRefForAPI(Sender: TObject);
    procedure HandleReleaseForAPI(Sender: TObject);
    procedure MetadataDCPHandle(Sender: TObject; const Update:TReferenceUpdate);

  public
    constructor Create;
    destructor Destroy; override;

    procedure SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint); virtual;
    procedure StartTransaction(const Tid: TTransactionId; Ctxt: TTXLocalContext); virtual;
    procedure Prepare(const Tid: TTransactionId; Opts:TOptimizeSet; FromScratch: boolean; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); virtual;
    procedure PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure Commit(const TId: TTransactionId; Phase: TMemDBCommitPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext); override;
    procedure Rollback(const TId: TTransactionId; Phase: TMemDBRollbackPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext); override;

    procedure Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean);

    property ParentDB: TMemDBDatabasePersistent read FParentDB;
    property Proxy: TMemDBEntityProxy read FProxy;
    property Interfaced: TMemDBAPIInterfacedObject read FInterfaced;
    property Metadata: TMemDBEntityMetadata read FMetadata;
    property FastTeardown: boolean read FFastTeardown write FFastTeardown;
  end;

  TMemDBFKMetaLists = record
    FReferringAdded,
    FReferredDeleted,
    FReferredAdded: TIndexedStoreO;
  end;

  //A temp struct we pass up the stack, to let functions
  //know what's what, and where.
  TMemDBFKMeta = record
    Tid: TTransactionId;
    Ctxt: TTXLocalContext;
    Opts: TOptimizeSet;
    Reindex: boolean; //strictness criteria changed.
    StrictMatch: boolean; //strict match
    TableReferring, TableReferred: TMemDbTablePersistent;
    IndexDefReferring, IndexDefReferred: TMemIndexDef;
    FieldDefsReferring, FieldDefsReferred: TMemFieldDefs;
    //IndexIdx and FieldIdx absolute in rearrangement cases.
    IndexDefReferringAbsIdx, IndexDefReferredAbsIdx: integer;
    FieldDefsReferringAbsIdx, FieldDefsReferredAbsIdx: TFieldOffsets;

    //Indexes in question.
    IndexReferring, IndexReferred: TMemDBIndex;
    //Whether newly created, or "evolving"
    IndexReferringLatestSel, IndexReferredLatestSel: TABSelType;

    Lists: TMemDBFKMetaLists;
  end;
  PMemDBFKMeta = ^TMemDBFKMeta;

  TMemDBForeignKeyPersistent = class(TMemDBEntity)
  private
  protected
    procedure CreateReferringAddedList(const Meta: TMemDBFKMeta);
    procedure TrimReferringAddedList(const Meta: TMemDBFKMeta);
    procedure CreateReferredDeletedList(const Meta: TMemDBFKMeta);
    procedure TrimReferredDeletedList(const Meta: TMemDBFKMeta);
    procedure CheckOutstandingCrossRefs(const Meta: TMemDBFKMeta);

    procedure CreateCheckForeignKeyRowSets(const Tid: TTransactionId; var Meta: TMemDBFKMeta);
  public
    constructor Create;
    destructor Destroy; override;

    function AnyChanges(const Tid:TTransactionId; Ctxt: TTXLocalContext): boolean; override;
    function AnyChangesForTid(const Tid: TTransactionId; Ctxt: TTXLocalContext): boolean; override;

    procedure SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint); override;
    procedure PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);override;
    procedure ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);override;
    procedure FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);override;
    procedure FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);override;

    procedure CheckAPITableDelete(const Tid: TTransactionId; TableName: string);
    procedure CheckAPIIndexDelete(const Tid: TTransactionId; IsoDeterminedTableName, IndexName: string);
    function HandleAPITableRename(const Tid: TTransactionId; OldName, NewName: string): boolean;
    function HandleAPIIndexRename(const Tid: TTransactionId; IsoDeterminedTableName, OldName, NewName: string): boolean;
  end;

  TFieldChangeType = (fctAdded,
                      fctDeleted,
                      fctChangedFieldNumber);

  TFieldChangeSet = set of TFieldChangeType;
  TFieldChangeArray = array of TFieldChangeSet;

  TIndexChangeType = (ictAdded,
                      ictDeleted,
                      ictChangedFieldNumber);

  TIndexChangeSet = set of TIndexChangeType;
  TIndexChangeArray = array of TIndexChangeSet;

  TMemDblBufListHelper = class;

  TCommitChangeMade = ( ccmAddedNewTagStructs,
                        ccmDeleteUnusedIndices,
                        ccmIndexesToTemporary);
  TCommitChangesMade = set of TCommitChangeMade;

{$IFDEF USE_TRACKABLES}
  TMemDBCursor = class(TTrackable)
{$ELSE}
  TMemDBCursor = class
{$ENDIF}
  private
    FRow: TMemDBRow;
    FPinTid: TTransactionId;
    //Some fields so we can do something sensible on deletion.
    FIterIndex: TMemDBIndexGeneric;

    //Since it's possible to have multiple TMemAPITableData objects
    //modifying the trees, we assume single threaded in one transaction,
    //but mods from multiple API objects might invalidate each others
    //INode references in cursors (because tree mods not row-local)
    //so FIterINode is only a hint. We add-ref it (because it is used
    //for tree searches), and we validate by looking it up before use,
    //and conveniently that tends to prefetch bits of indexes we need).
    FIterInode: TMemDBIndexLeafGeneric;
    FIterInc: TMemAPIPosition;
    FTidLocal: TTidLocal;
    FPinned: boolean;
  protected
  public
    procedure SetPinned;
    procedure SetIterInc(Inc: TMemAPIPosition);
    procedure SetFields(const Tid: TTransactionId;
                        NewRow: TMemDBRow;
                        INode: TMemDBIndexLeafGeneric;
                        Index: TMemDbIndexGeneric;
                        Inc: TMemAPIPosition;
                        TidLocal: TTidLocal);
    destructor Destroy; override;
    property PinTid: TTRansactionId read FPinTid;
    property Row: TMemDBRow read FRow;
    property IterIndex: TMemDBIndexGeneric read FIterIndex;
    property IterINode: TMemDbIndexLeafGeneric read FIterINode;
    property IterInc: TMemAPIPosition read FIterInc;
    property TidLocal: TTidLocal read FTidLocal;
    property DataPinned: boolean read FPinned;
  end;

  TTidLocal = class(TLSLObject)
  private
    FTidLocalLinks: TDLEntry;
    FParentTable: TMemDBTablePersistent;
    FTid: TTransactionId;

    FDataChanged: boolean;
    FDataChangePrePrepare: boolean;
    FLayoutChangeRequired: boolean;
    FIndexingChangeRequired: boolean;

    FIndexHelper, FFieldHelper: TMemDblBufListHelper;
    FEmptyList: TMemStreamableList;
    FIndexChangesets: TIndexChangeArray;
    FFieldChangesets: TFieldChangeArray;

    FLocalIndexCopies: TReffedList;
    FNewBuildIndices: TReffedList;

    FInternalIndexCopy: TMemDBIndexInternal;
    FTmpDeleting: TMemDBIndexInternal;
    FInternalIndexChangeset: TIndexChangeset;

    FCPRows: TIndexedStoreO; //Rows changed or pinned by cur Txion.

    //Cached metadata.
    FCachedCur: TMemDbStreamable;
    FCachedNxt: TMemDbStreamable;
    FCachedCurValid, FCachedNxtValid: boolean;
    //Re-entrancy check. A pin or mod by *anyone else* clears our caches.
    FCacheReenter: boolean;

    function LookaheadHelper(Stream: TStream; Scratch: boolean; var Created: boolean): TMemDBRow;

    procedure CheckTableRowCount;
    procedure CheckChangedRowStructure;
    procedure RowLocalPreCommit(Opts: TOptimizeSet; const Compat: TMemDBCompatOptions);

    procedure InitialUpdate;
    procedure UpdateNHelpers;
    procedure DimensionChangesets(PinReason: TPinReason);
    procedure ReGenChangesets(PinReason: TPinReason);

    procedure HandleHelperChangeRequest(Sender: TObject);

    procedure AdjustTableStructureForMetadata;

    procedure Init(Parent: TMemDBTablePersistent; const Tid: TTransactionId);

    function ChangedRowCount: Int64;

    procedure ToJournal(Stream: TStream; const Compat: TMemDBCompatOptions);
    procedure ToScratchSynchronous(Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
    procedure ToScratchAsynchronous(Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
    procedure FromJournal(Stream: TStream; const ReplayDets: TMemDBJournalReplayDetails);
    procedure FromScratch(Stream: TStream; Opts:TOptimizeSet; const ReplayDets: TMemDBJournalReplayDetails);

    procedure PreCommit(Opts: TOptimizeSet;  const Compat: TMemDBCompatOptions);
    procedure Commit;
    procedure Rollback;

    procedure IndexCommit(Ctxt: TTXLocalContext);
    procedure IndexRollback(Ctxt: TTXLocalContext);

    function CalcLargeCacheSize: integer;
    function ThrottleBuildCheckPartialIndexParallel(Ref1, Ref2: pointer): pointer;
    function ThrottleBuildCheckPartialInternalIndexParallel(Ref1, Ref2: pointer): pointer;
    function BuildCheckPartialIndexParallel(Ref1, Ref2: pointer): pointer;
    function BuildCheckPartialInternalIndexParallel(Ref1, Ref2: pointer): pointer;
    procedure BuildCheckPartialIndexes(Opts:TOptimizeSet);

    function ThrottleBuildValidateNewIndexParallel(Ref1, Ref2: pointer): pointer;
    function ThrottleBuildValidateInternalIndexParallel(Ref1, Ref2: pointer): pointer;
    function BuildValidateNewIndexParallel(Ref1, Ref2: pointer): pointer;
    function BuildValidateInternalIndexParallel(Ref1, Ref2: pointer): pointer;
    procedure BuildValidateNewIndexesCommon(LocalIter: boolean; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions);
    procedure BuildValidateNewIndexesOutsideCommitLock(Opts:TOptimizeSet; const Compat: TMemDBCompatOptions);
    procedure BuildValidateNewIndexesInsideCommitLock(Opts:TOptimizeSet; const Compat: TMemDBCompatOptions);

    procedure RowCPTidHandle(Sender: TObject; const Update: TTidUpdate);

    function GetIPinForIndex(Row: TMemDBRow; Index: TMemDbIndexGeneric; IndexSel: TAbSelType; var IPinListTmp: TList): PMemDbIndexPin;

    procedure DestroyCommon; //Called by both destructor and reset.
  public
    constructor Create;
    procedure CreateCachedInternals(const Tid: TTransactionId);
    destructor Destroy; override;
    procedure CreateFromCache(Cache: TLSLCache); override;
    procedure Reset(Cache: TLSLCache); override;

    procedure UpdateLayout(PinReason: TPinReason);

    function GetUserIndexRoot(var Idx: TMemIndexDef; IdxName: string): TMemDBIndexGeneric;

    function UserMoveToRowByIndexRoot(IRoot: TMemDBIndexGeneric; //Generic, internal index allowed.
                                      Cursor: TMemDBCursor;
                                      Pos: TMemAPIPosition): TMemDBCursor;

    function UserFindRowByIndexRoot(IndexDef: TMemIndexDef;
                                    FieldDefs: TMemFieldDefs;
                                    FieldAbsIdxs: TFieldOffsets;
                                    IRoot: TMemDbIndex; //Specific, must be user index.
                                    const DataRecs: TMemDbFieldDataRecs;
                                    _Near: boolean): TMemDbCursor;

    function UserDeleteRow(Cursor: TMemDbCursor; AutoInc: boolean): TMemDBCursor;
    function UserWriteRowData(Cursor:TMemDbCursor; FieldList: TMemStreamableList): TMemDBCursor;

    //Cached metadata functions.
    //These ONLY to be invoked single-threadedly by User API code, not internal handling.
    procedure META_CurIndexDefToFieldDefs(IndexDef: TMemIndexDef; var FieldDefs: TMemFieldDefs; var FieldAbsIdxs: TFieldOffsets);
    function META_CurFieldDefList: TMemStreamableList;
    function META_FieldsByNames(selType: TABSelType; const Names: TMDBFieldNames; var AbsIdxs: TFieldOffsets; PinReason: TPinReason): TMemFieldDefs;
    function META_FieldByName(selType: TABSelType; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemFieldDef;
    function META_IndexByName(selType: TABSelType; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemIndexDef;

    procedure InvalidateCachedCur;
    procedure InvalidateCachedNxtTid;
    //Cached metadata functions.
    //These ONLY to be invoked single-threadedly by User API code, not internal handling.
    function META_PinCurrent(Reason: TPinReason): TMemDBStreamable;
    function META_GetNext: TMemDBStreamable;
    function META_GetPinLatest(var BufSelected: TAbSelType;
                               Reason: TPinReason): TMemDBStreamable;

    property DataChanged: boolean read FDataChanged;
    property DataChangePrePrepare: boolean read FDataChangePrePrepare write FDataChangePrePrepare;
    property LayoutChangeRequired: boolean read FLayoutChangeRequired;
    property Tid: TTransactionId read FTid;
  end;

  TRowIndexNode = class(TIndexNode)
  protected
    function CompareItems(OwnItem, OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer; override;
  end;

  TRowSearchVal = class(TRowIndexNode)
  private
    FGuid: TGuid; //Row GUID.
  protected
    function CompareItems(OwnItem, OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer; override;
    procedure Init(const RowGuid: TGuid);
  end;

  //Prohibits operations on all rows in a table whilst it is being modified.
  //Better to abort the silly little transactions changing individual rows
  //than one big one restructuring the table.
{$IFDEF USE_TRACKABLES}
  TRowChangeLock = class(TTrackable)
  public
{$ELSE}
  TRowChangeLock = record
{$ENDIF}
    FSiblings: TDLEntry;
    Tid: TTransactionId;
    ProhibitAdd, ProhibitChange, ProhibitDelete: boolean;
    AbortOther: boolean;
    NeedAbort: boolean;
  end;
{$IFDEF USE_TRACKABLES}
  PRowChangeLock = TRowChangeLock;
{$ELSE}
  PRowChangeLock = ^TRowChangeLock;
{$ENDIF}


  TMemDBTablePersistent = class(TMemDBEntity)
  private
    FMasterRowLock: TCriticalSection;
    FRowChangeLocks: TDLEntry;
    //Addition locks possibly the first of many smaller scale locks, but
    //at the moment, it's still doing FK's and indices under the
    //master commit lock. This area will be improved in future.
    FMasterRowList: TIndexedStoreO;

    FTidLocalLock: TCriticalSection;
    FTidLocalStructures: TDLEntry;
    //No Meta index lock here - it's DB global
    //for snapshot index/meta consistency.
    FMasterIndexes: TReffedList;
    FMasterInternalIndex: TMemDBIndexInternal;

  protected
    function TableFastTeardown(Ref1, Ref2: pointer):pointer;

    //Returns whether Row lock newly created; Called Under master row lock.
    function AddAllRowProhibitForTableMod(const Tid:TTransactionId): boolean;
    //Returns whether Row lock newly created; Called Under master row lock.
    function AddRowAddProhibitForSerialisable(const Tid: TTransactionId): boolean;

    //Returns whether Row lock newly created; Called Under master row lock.
    function AddRowProhibitLock(const Tid: TTransactionId;
      ProhibitAdd, ProhibitChange, ProhibitDelete, AbortOther: boolean): boolean;

    procedure CheckRowProhibitOps(const Tid: TTransactionId);

    procedure HandleRowProhibitOp(const Tid: TTRansactionId;
                                  Added, Changed, Deleted: boolean);

{$IFOPT C+}
    function FindRowProhibitLock(const Tid: TTransactionId; AbortOther: boolean): PRowChangeLock;
{$ENDIF}
    procedure FindRmRowProhibitLock(const Tid: TTransactionId; AbortOther: boolean);
    procedure FindRmRowProhibitLocks(const Tid: TTransactionId);


    function NewRowProhibitLock: PRowChangeLock;
    procedure DisposeRowProhibitLock(Lock: PRowChangeLock);

    procedure RowDCPHandleAndForward(Sender: TObject; const Update: TReferenceUpdate);
    procedure RowCPTidHandleAndForward(Sender: TObject; const Update: TTidUpdate);

    procedure HandleAddRefForTidLocal(Sender: TObject);
    procedure HandleReleaseForTidLocal(Sender: TObject);

    procedure HandleAddRefForData(Sender: TObject);
    procedure HandleReleaseForData(Sender: TObject);

    function GetTidLocal(const Tid: TTransactionId): TTidLocal;

    function GetMakeListHelpers(const Tid: TTransactionId;
                                var FieldHelper: TMemDblBufListHelper;
                                var IndexHelper: TMemDblBufListHelper): TTidLocal;

    procedure GetCurrNxtMetaCopiesEx(const Tid: TTransactionId;
                                     var CC, NC: TMemTableMetadataItem;
                                     var CCFieldCount, CCIndexCount,
                                     NCFieldCount, NCINdexCount: integer;
                                     PinReason: TPinReason);

    procedure GetCurrNxtMetaCopies(const Tid: TTransactionId;
                                   var CC, NC: TMemTableMetadataItem;
                                   PinReason: TPinReason);

    procedure LookaheadHelper(Stream: TStream;
                              var MetadataInStream: boolean;
                              var DataInStream: boolean);

    procedure InvalidateCachedCur(const Tid: TTransactionId);
    procedure InvalidateCachedNxtTid(const Tid: TTransactionId);
  public
    function GetOptTidLocal(const Tid: TTransactionId): TTidLocal;

    constructor Create;
    destructor Destroy; override;

    procedure SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint); override;
    procedure StartTransaction(const Tid: TTRansactionId; Ctxt: TTXLocalContext); override;
    procedure Prepare(const Tid: TTransactionId; Opts:TOptimizeSet; FromScratch: boolean; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;

    procedure ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails); override;
    procedure FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails); override;

    procedure PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure Commit(const TId: TTransactionId; Phase: TMemDBCommitPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext); override;
    procedure Rollback(const TId: TTransactionId; Phase: TMemDBRollbackPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext); override;

    function DataChangedForTid(const Tid:TTransactionId): boolean;
    function LayoutChangesRequiredForTid(const Tid: TTransactionId): boolean;
    function AnyChanges(const Tid:TTransactionId; Ctxt: TTXLocalContext): boolean; override;
    function AnyChangesForTid(const Tid: TTransactionId; Ctxt: TTXLocalContext): boolean; override;

    //Non-cached metadata access.
    function FieldsByNames(const AB: TBufSelector; const Names: TMDBFieldNames; var AbsIdxs: TFieldOffsets; PinReason: TPinReason): TMemFieldDefs;
    function FieldByName(const AB: TBufSelector; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemFieldDef;
    function IndexByName(const AB: TBufSelector; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemIndexDef;

    function GetUserTidLocalIndexRoot(TidLocal: TTidLocal; var Idx: TMemIndexDef; IdxName: string): TMemDBIndexGeneric;
  end;

  TMemDBEntityChangeType = (
    mectNewTable,
    mectNewFK,
    mectChangedDeletedEntity,
    mectChangedDataTable
  );

  TMemDbEntityProxy = class(TReffedProxy)
  protected
    FSiblings:TDLEntry;
  public
    constructor Create;
  end;

  TMemDBDatabasePersistent = class(TMemDBJournalCreator)
  private
  protected
    FFastTeardown: boolean;

    //Stripe locking performance degrades if more threads than CPU's,
    //because threads become idle holding striped rowlocks. Hence the throttling.
    FPolicies: TOptimizePolicies;
    FEntityThrottle: TSemaphore;
    FIndexThrottle: TSemaphore;

    FInterfaced: TMemDBAPIInterfacedObject;
    FEntityLock: TCriticalSection;
    FEntityList: TDLEntry;

    FCommitLock: TCriticalSection;
    FMetaIndexLock: TCriticalSection;

    function DBFastTeardown(Ref1, Ref2: pointer):pointer;

    function HandleTransactedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;virtual;
    function HandleGlobalObjRequest(Session: TObject; ID: TMemDBAPIId): TMemDBGlobalAPI;virtual;
    procedure LookaheadHelper(Stream: TStream;
                             var ChangeType: TMemDBEntityChangeType;
                             var EntityName: string);
    //Atomically get and assemble list of entities.
    //Use with care: entities actually registered to a transaction may be more
    //sensible / useful.
    function AssembleEntityList: TReffedList;
  public
    function EntitiesByName(const AB:TBufSelector; Name: string; PinReason: TPinReason; Ctxt: TTXLocalContext; IsoOverride: boolean): TMemDBEntity;

    procedure SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint; Ctxt: TTXLocalContext); virtual;

    function PrepareParallel(Ref1, Ref2: pointer):pointer;
    procedure Prepare(const Tid: TTransactionId; Opts:TOptimizeSet; FromScratch: boolean; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); virtual;
    procedure StartTransaction(const Tid: TTRansactionId; Ctxt: TTXLocalContext); virtual;

    procedure ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails); override;
    procedure FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails); override;

    function AnyChangesForTid(const TId: TTransactionId; Ctxt: TTXLocalContext): boolean; override;
    function AnyChanges(const Tid: TTransactionId; Ctxt: TTXLocalContext): boolean; override;

    function PreCommitParallel(Ref1, Ref2: pointer):pointer;
    function CommitParallel(Ref1, Ref2: pointer): pointer;
    function RollbackParallel(Ref1, Ref2: pointer): pointer;

    procedure PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase;  Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext); override;
    procedure Commit(const TId: TTransactionId; Phase: TMemDBCommitPhase;  Opts:TOptimizeSet; Ctxt: TTXLocalContext); override;
    procedure Rollback(const TId: TTransactionId; Phase: TMemDBRollbackPhase;  Opts:TOptimizeSet; Ctxt: TTXLocalContext); override;

    constructor Create;
    destructor Destroy; override;

    procedure CheckAPITableDelete(const Tid: TTransactionId; Ctxt: TTXLocalContext; TableName: string);
    procedure CheckAPIIndexDelete(const Tid: TTransactionId; Ctxt: TTXLocalContext; IsoDeterminedTableName, IndexName: string);
    function HandleAPITableRename(const Tid: TTransactionId; Ctxt: TTXLocalContext; OldName, NewName: string): boolean;
    function HandleAPIIndexRename(const Tid: TTransactionId; Ctxt: TTXLocalContext; IsoDeterminedTableName, OldName, NewName: string): boolean;

    property Interfaced: TMemDBAPIInterfacedObject read FInterfaced;
    property CommitLock: TCriticalSection read FCommitLock;
    property MetaIndexLock: TCriticalSection read FMetaIndexLock;
    property FastTeardown: boolean read FFastTeardown write FFastTeardown;
  end;

  //Helper class to manage A/B buffered lists.
  //Handles two lists of "stuff", where one is in a current buffer,
  //and one is in a next buffer. Can request list clone,
  //Will create delete sentinels as necessary.

{$IFDEF USE_TRACKABLES}
  TMemDblBufListHelper = class(TTrackable)
{$ELSE}
  TMemDblBufListHelper = class
{$ENDIF}
  private
    FOnChangeRequest: TNotifyEvent;
  protected
    FCurrentList, FNextList: TMemStreamableList;
    procedure Changing;
    procedure SetABList(const AB: TAbSelType; New: TMemStreamableList);
    function GetABList(const AB: TAbSelType): TMemStreamableList;

    function GetNonDeletedCount: integer;
    function GetNonDeletedItem(Idx: integer): TMemDBStreamable;
    function GetCount: integer;
    function GetItem(Idx: integer): TMemDBStreamable;
    function ModifyInternal(Index: integer; var OldObj: boolean): TMemDBStreamable; //returns obj in list.
    procedure DeleteInternal(Index: integer; var OldObj: boolean); //deletes object as well
    function AddInternalNoRef(New: TMemDBStreamable; var OldObj: boolean; Index: integer = -1): integer; //returns raw index, takes ownership.

    procedure GetChildValidPtrs(Idx: integer; var Current: TMemDBStreamable; var Next: TMemDBStreamable);
    function GetChildAdded(Idx: integer): boolean;
    function GetChildModified(Idx: integer): boolean;
    function GetChildDeleted(Idx: integer): boolean;
    function GetChildNull(Idx: integer): boolean;
  public
    destructor Destroy; override;
    //These function always return the NEW object.
    //Be prepared for delete sentinels to appear in the list,
    //Hence the count will not necessarily change after delete calls.

    function Modify(Index: integer): TMemDBStreamable; //returns obj in list.
    //Don't allow arbitrary insertion, but can add back in previously deleted items.
    function AddNoRef(New: TMemDBStreamable; Index: integer = -1): integer; //returns raw index, takes ownership.
    procedure Delete(Index: integer); //deletes object as well

    function ModifyND(Index: integer): TMemDBStreamable; //returns obj in list.
    //Don't allow arbitrary insertion, but can add back in previously deleted items.
    function AddNDNoRef(New: TMemDBStreamable; Index: integer = -1): integer; //returns raw index, takes ownership.
    procedure DeleteND(Index: integer); //deletes object as well

    function RawIndexToNdIndex(Index: integer): integer;
    function NdIndexToRawIndex(NdIndex: integer): integer;

    procedure ClearLists;

    property Count: integer read GetCount;
    property Items[Idx: integer]: TMemDBStreamable read GetItem; //Gets most recent set.
    property NonDeletedCount: integer read GetNonDeletedCount;
    property NonDeletedItems[Idx: integer]: TMemDBStreamable read GetNonDeletedItem;

    //Consistency properties for children.
    //Indexing is raw (all items)
    property ChildAdded[Idx: integer]: boolean read GetChildAdded;
    property ChildModified[Idx:integer]: boolean read GetChildModified;
    property ChildDeleted[Idx: integer]: boolean read GetChildDeleted;
    property ChildNull[Idx: integer]: boolean read GetChildNull;

    property List[const AB: TAbSelType]: TMemStreamableList read GetABList write SetABList;
    property OnChangeRequest: TNotifyEvent read FOnChangeRequest write FOnChangeRequest;
  end;

//Moved from TMemDBTableMetadata
function FieldsByNamesInt(MetadataCopy: TMemTableMetadataItem; const Names:TMDBFieldNames; var AbsIndexes: TFieldOffsets): TMemFieldDefs;
function FieldByNameInt(MetadataCopy: TMemTableMetadataItem; const Name:string; var AbsIndex: integer): TMemFieldDef;
function IndexByNameInt(MetadataCopy: TMemTableMetadataItem; const Name:string; var AbsIndex: integer): TMemIndexDef;

//Would like to put in Mics, but requires streamable list decl.

function BuildMultiDataRecs(FieldList: TMemStreamableList;
                            const AbsFieldOffsets: TFieldOffsets): TMemDbFieldDataRecs;

function SameLayoutFieldsSame(A,B: TMemStreamableList; const FieldOffsets: TFieldOffsets): boolean;

function DiffLayoutFieldsSame(A: TMemStreamableList; const AOffsets: TFieldOffsets;
                              B: TMemStreamableList; const BOffsets: TFieldOffsets): boolean;

function AllFieldsZero(FieldList: TMemStreamableList;
                            const AbsFieldOffsets: TFieldOffsets): boolean;

function FieldOffsetsSame(const A: TFieldOffsets; const B: TFieldOffsets): boolean;

const
  S_TABLE_DATA_CHANGED = 'Cannot change table field layout when uncommitted data changes.';
  S_FIELD_LAYOUT_CHANGED = 'Cannot change table data when uncommited field layout changes.';
  //Now indexes are CoW Tid local, a small amount of API code finds its way here.
  S_API_INDEX_NAME_NOT_FOUND = 'Index name not found.';

implementation

uses
  SysUtils, MemDB2, NullStream, MemDB2Api, Parallelizer, MemDB2ObjectCaches, Math;

const
  S_COMMMIT_CONSISTENCY_OBJS = 'Commit consistency check failed: Duplicate table or foreign key names.';
  S_MISSING_FIELD_DEF = 'Field definition missing.';
  S_NO_FIELDS_IN_INDEX = 'No fields in index';
  S_FIELD_NAME_EMPTY = 'Field name empty.';
  S_DUP_FIELD_NAMES = 'Duplicate field names.';
  S_BAD_FIELD_INDEX = 'Bad field index.';
  S_MISSING_INDEX_DEF = 'Missing index def';
  S_INDEX_NAME_EMPTY = 'Index name empty';
  S_DUP_INDEX_NAMES = 'Duplicate index names';
  S_FIELD_CHANGED_TYPE = 'Fields may not change type after being created';
  S_PRE_COMMIT_CHECK_INTERNAL = 'Pre commit check internal error.';
  S_INDEX_FIELD_COUNT_SHOULD_BE_CONSTANT = 'Indexes should referencea constant number of fields once created.';
  S_INDEX_DOES_NOT_REFERENCE_FIELD = 'Index does not reference a valid field';
  S_INDEX_UNDERLYING_FIELD_CHANGED = 'Can''t change index to reference a different field.';
  S_INDEXED_FIELD_CHANGED_TYPE = 'Can''t change field type if it is indexed.';
  S_INDEX_CHANGED_ATTRS = 'Index has changed attributes since created, not allowed.';
  S_INDEX_BAD_FIELD_TYPE = 'This type of field cannot be indexed (float or blob?)';
  S_INDEX_CONSTRAINT_ZERO = 'Index attributes require combination of fields not zero.';
  S_INDEX_CONSTRAINT_NOT_NULL = 'Index attributes require fields not null.';
  S_INDEX_CONSTRAINT_UNIQUE = 'Index attributes require fields unique.';
  S_FROM_SCRATCH_REQUIRES_EMPTY_OBJ = 'Journal replay from scratch must start with empty objects.';
  S_INTERNAL_CHECKING_STRUCTURE = 'Internal error checking changed row structure';
  S_FIELDS_NOT_SAME_AS_META = 'Changed fields not the same as metadata';
  S_FIELDS_NOT_SAME_AS_META_WRITING = 'Changed fields not the same as metadata; Writing and API checks passed!';
  S_TABLE_WITH_NO_FIELDS_HAS_ROWS = 'Streamed in table has rows but no fields!';
  S_JOURNAL_REPLAY_NAMES_INCONSISTENT = 'Journal replay, names inconsistent.';
  S_FK_FIELD_MISSING = 'Foreign key relationship: required data is missing.';
  S_FK_REFERENCES_TABLE = 'Cannot delete table, it is referenced by a foreign key.';
  S_FK_REFERENCES_INDEX = 'Cannot delete index, it is referenced by a foreign key.';

  S_API_TRANSACTION_IS_RO = 'Write operation attempted in read-only transaction.';
  S_API_NO_SUCH_API_OBJECT = 'Getting API object: No API object, bad handle, or API ID not supported.';
  S_API_NEXT_PREV_REQUIRES_CURRENT_ROW =
    'Navigating to next or previous row requires that you be on a row to start with.';
  S_API_SEARCH_VAL_BAD_TYPE = 'Search key data must be of same type as field.';
  S_API_SEARCH_BAD_FIELD_COUNT = 'Bad field count in search data, or indexed fields';
  S_API_SEARCH_NO_INDEX_SPECIFIED = 'No index tag specified for API search on user index';
  S_FK_TABLE_NOT_FOUND = 'Table not found checking foreign key relationship.';
  S_FK_INDEX_NOT_FOUND = 'Index not found checking foreign key relationship.';
  S_FK_INDEX_FIELD_INTERNAL = 'Internal error checking foreign keys: field/index rearrangement.';
  S_INDEX_FOR_FK_UNIQUE_ATTR = 'Index referenced by foreign key must have unique attr set.';
  S_INDEX_REFERRED_FOR_FK_NOT_NULL_ATTR = 'Index referenced by foreign key must have not NULL attr set.';
  S_FK_INDEXES_DIFF_FIELDCOUNT = 'Indexes in foreign key must have same number of associated fields.';
  S_FK_FIELDS_DIFFERENT_TYPES = 'Fields in foreign key relationship must have same types.';
  S_FK_INTERNAL = 'Foreign key validation, internal error.';
  S_FK_INTERNAL_INDEX_SEL = 'Foreign key validation, internal error: index selectors not as expected';
  S_FK_NOT_IN_REFERRED_TABLE = 'Foreign key: trying to add a key not found in referred table.';
  S_FK_IN_REFERRING_TABLE = 'Foreign key: trying to delete a key found in referring table.';
  S_ROW_IDS_DISAGREE = 'Journal replay: RowID''s disagree';
  S_INDEXED_LIST_LOOKAHEAD_FAILED = 'Indexed list lookahead failed, tag: ';
  S_TABLE_LOOKAHEAD_FAILED = 'Table lookahead failed, tag: ';
  S_DATABASE_LOOKAHEAD_FAILED = 'Main DB lookahead failed, tag: ';
  S_FOREIGN_KEY_UNDERLYING_TABLE_CHANGED = 'Table underlying foreign key changed location. Should be constant in spite of multi-renames.';
  S_FOREIGN_KEY_UNDERLYING_INDEX_CHANGED = 'Index underlying foreign key changed location. Should be constant in spite of multi-renames.';
  S_FOREIGN_KEY_UNDERLYING_FIELD_CHANGED = 'Field underlying foreign key changed location. Should be constant in spite of multi-renames.';
  S_FIELD_LIST_BAD_FOR_COLLATION = 'Collating data for index: Field list bad.';
  S_ZERO_LENGTH_FIELD_LIST_COLLATING = 'Collating data for index: Field list empty.';
  S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION = 'Collating data for index: Field data empty';
  S_FIELDS_DIFFERENT_FORMAT_IN_INDEX_COLLATION_1 = 'Collating data for index: Fields different format (1).';
  S_FIELDS_DIFFERENT_FORMAT_IN_INDEX_COLLATION_2 = 'Collating data for index: Fields different format (2).';
  S_FIELD_LIST_BAD_FOR_COMPARISON = 'Bad field list object comparing sets of fields.';
  S_ZERO_LENGTH_FIELD_LIST_COMPARING = 'Comparing sets of fields, given a zero length field list.';
  S_DIFF_LENGTH_FIELD_LIST_COMPARING = 'Comparing sets of fields, given different length field lists.';
  S_CURSOR_HAS_NO_ROW_AT_MODIFY = 'User mod of fields broken: no cursor assigned.';
  S_CURSOR_NOT_ASSIGNED_AT_DELETE = 'User delete of row broken: no cursor assigned';
  S_JOURNAL_ROW_NOT_NEW = 'Expected row to be newly added, but it isn''t.';
  S_JOURNAL_REPLAY_DUP_INST_ENTITY = 'Journal replay failed, trying to overwrite duplicate named entity.';
  S_JOURNAL_REPLAY_DUP_INST_ID = 'Journal replay failed, duplicate Row ID.';
  S_INTERNAL_INDEXING_ERROR = 'Internal indexing error (RowId''s).';
  S_JOURNAL_DATA_WITH_LAYOUT_CHANGE = 'Not allowed: Journal entry has both field rearrangement and data.';
  S_DATA_AND_LAYOUT_CHANGE_TO_JOURNAL = 'Not allowed: Table has both changed data and layout to journal!';
  S_ROW_MAINT_INTERNAL = 'Row maintenance: Expect commit/rollback from lookaside in order.';
  S_CONCURRENT_MODIFY_DURING_REPLAY = 'Unexpected concurrent journal modification during replay.';
  S_MODIFIED_CONCURRENT_ROW_OP = 'Aborted. Concurrency conflict. (Changing rows whilst other tx changes layout). Retry?';
  S_MODIFIED_CONCURRENT_ROW_OP2 = 'Aborted. Concurrency conflict (2). (Other Tx added rows, but we are ilSerialisable). Retry?';
  S_INTERNAL_REGEN_CHANGESETS = 'Internal error regenating changesets.';
  S_INDEX_FIELD_COUNTS_BAD_1 = 'Regen changesets: Query fields for index gave bad data (1).';
  S_INDEX_FIELD_COUNTS_BAD_2 = 'Regen changesets: Query fields for index gave bad data (2).';
  S_INDEX_REARRANGE_BAD = 'Regen changesets: Abs/Rel index field check failed despite previous checks.';
  S_TABLE_ADJUST_CONCURRENCY_CONFLICT = 'Concurrency conflict adjusting table format.';
  S_TABLE_ADJUST_REPEAT_FAILED = 'Repeated attempt to adjust table structure failed, time to rollback and start again.';
  S_TABLE_ADJUST_FAILED_1 = 'Internal error adjusting table structure (1).';
  S_TABLE_ADJUST_FAILED_2 = 'Internal error adjusting table structure (2).';
  S_MOVE_ROW_NOT_VALID_POSITION = 'User move of row must specify a valid position/direction.';
  S_LOCAL_INDEX_DELETION_BAD_1 = 'Local index deletion failed or duplicate. (1) (see note)';
  //Note. Same as note below. with respect to INode location.
  S_LOCAL_INDEX_DELETION_BAD_2 = 'Local index deletion failed or duplicate. (2)';
  S_LOCAL_INDEX_INSERTION_DUPLICATE = 'Local index insertion duplicate.';
  S_LOCAL_INDEX_INSERTION_BAD_1 = 'Local index insertion failed (1).';
  S_LOCAL_INDEX_INSERTION_BAD_2 = 'Local index insertion failed (2).';
  S_INDEX_PIN_COLLATION_BAD = 'Index pin collation bad: Unexpected number of local INodes.';
  S_NAV_TABLE_METADATA_NOT_COMMITED = 'No committed metadata for this table (nav level)';
  S_FIELD_LIST_BAD_FOR_SV_COMPARISON = 'Field list bad (searchval comparison)';
  S_ZERO_LENGTH_FIELD_LIST_COMPARING_SV = 'Field list empty (searchval comparison)';
  S_SV_FIELD_COUNT_INCONSISTENT = 'Field count inconsistent (searchval comparison)';
  S_SV_FIELD_OFFSET_OOR = 'Field offset out of range (searchval comparison)';
  S_SV_FIELD_BAD = 'Field empty or deleted (searchval comparison)';
  S_SV_FIELDS_DIFFERENT_FORMAT = 'Field formats do not match (seachval comparison)';
  S_TABLE_FORMAT_CONCURRENTLY_CHANGED_NAV_0 = 'Concurrency: Table format changed whilst iterating (Nav 0).';
  S_TABLE_FORMAT_CONCURRENTLY_CHANGED_NAV_1 = 'Concurrency: Table format changed whilst iterating (Nav 1).';
  S_ROW_DELETED_NAV_0 = 'Row unexpectedly deleted (Nav 0).';
  S_ROW_DELETED_NAV_1 = 'Row unexpectedly deleted (Nav 1).';
  S_FIELDS_DONT_MATCH_IN_SEARCH = 'Internal error: Search Succeeded. but fields don''t match.';
  S_NEXT_PREV_BY_IDX_INODE_FIND_FAILED = 'Next/Previous by Idx. Couldn''t find INode for index (see note).';
  //Note. Possible to not get the INode if row deleted by a different API object in same Txion,
  //regardless of concurrency issues.
  S_ERROR_GETTING_OFFSETS_IN_INDEX_BUILD = 'Error getting field defs/offsets during index build';
  S_PIN_FAILED_DURING_INDEX_BUILD = 'Pin for INode failed during index build';
  S_PIN_FAILED_DURING_INTERNAL_INDEX_BUILD = 'Pin for INode failed during internal index build';
  S_INSERT_FAILED_DURING_INDEX_BUILD = 'Tree insertion failed during index build.';
  S_INSERT_FAILED_DURING_INTERNAL_INDEX_BUILD = 'Tree insertion failed during internal index build.';
  S_PIN_FIELDS_FAILURE_DURING_INDEX_VALIDATE = 'Pin fields failed during index validate, despite OK cursor.';
  S_SPARSENESS_DIFFERS_CHECKING_INDEX = 'Row formats differ checking index (should be all sparse, or all compact).';
  S_ERROR_IPINS_MODIFYING_INDEX = 'Confusion with IPins modifying index.';
  S_ERROR_IPINS_MODIFYING_INDEX_ALIAS = 'Confusion with IPins modifying index (Alias optimization).';
  S_ERROR_MODIFYING_INDEX_REMOVE = 'Failed to remove from tree during index modification.';
  S_ERROR_MODIFYING_INTERNAL_INDEX_REMOVE = 'Failed to remove from tree during internal index modification.';
  S_ERROR_FINDING_PIN_FOR_INDEX_REMOVE = 'Error finding INode/Pin for index remove';
  S_ERROR_FINDING_PIN_FOR_INTERNAL_INDEX_REMOVE = 'Error finding INode/Pin for internal index remove';
  S_ERROR_UNEXPECTED_PIN_FOR_INDEX_REMOVE = 'Unexpected extra INode/Pin for index remove';
  S_ERROR_UNEXPECTED_PIN_FOR_INTERNAL_INDEX_REMOVE = 'Unexpected extra INode/Pin for internal index remove';
  S_INTERNAL_ERROR_EVOLVING_1 = 'Internal error (index/pin consistency).';
  S_INTERNAL_ERROR_EVOLVING_INTERNAL_1 = 'Internal error (index/pin consistency) for internal index.';
  S_ERROR_PINNING_INDEX_ADD = 'Error adding pin during index modification.';
  S_ERROR_MODIFYING_INDEX_ADD = 'Error adding to tree during index modification.';
  S_ERROR_PINNING_INTERNAL_INDEX_ADD = 'Error adding pin during internal index modification.';
  S_ERROR_MODIFYING_INTERNAL_INDEX_ADD = 'Error adding to tree during internal index modification.';
  S_ERROR_GETTING_OFFSETS_IN_INDEX_VALIDATE = 'Error getting field defs/offsets during index validation';
  S_OFFSETS_UNEXPECTED_VALIDATING = 'Unexpected field offsets validating existing index.';
  S_EXPECTED_TID_LOCAL = 'Expected transaction local datastructures.';
  S_FKEYS_INTERNAL_1 = 'Foreign key checking internal error 1.';
  S_FKEYS_INTERNAL_2 = 'Foreign key checking internal error 2.';
  S_FKEYS_INTERNAL_3 = 'Foreign key checking internal error 3.';
  S_FKEYS_INTERNAL_4 = 'Foreign key checking internal error 4.';
  S_FKEYS_INTERNAL_5 = 'Foreign key checking internal error 5.';
  S_FKEYS_INTERNAL_6 = 'Foreign key checking internal error 6.';
  S_FKEYS_INTERNAL_7 = 'Foreign key checking internal error 7.';
  S_ENTITY_LIST_CONFUSION_CHECKING_CHANGES = 'Error: did not expect async mod of entity lists at this time.';
  S_API_TABLE_METADATA_NOT_COMMITED = 'No committed metadata for this table (api level)';
  S_INTERNAL_LIST_ERROR_REPLAY = 'Internal error: Master row list / index on journal replay.';
  S_INTERNAL_LIST_ERROR_ROW_HANDLING = 'Internal error adding / removing from master row list during change.';
  S_ASYNC_CHECK_NO_INDEX_ROOT = 'Async checkpoint: No index root.';
  S_ASYNC_CHECK_NO_FIELD_DEFS = 'Async checkpoint: No field defs for table.';
  S_ASYNC_CHECK_PIN_FROM_INODE_FAILED = 'Async checkpoint: Pin from INode failed.';
  S_ASYNC_CHECK_BAD_FORMAT = 'Async checkpoint: Row format check failed.';

{ Misc Functions }

function BuildMultiDataRecs(FieldList: TMemStreamableList;
                          const AbsFieldOffsets: TFieldOffsets): TMemDbFieldDataRecs;
var
  i, L: integer;
  F: TObject;
  FieldData: TMemFieldData;
begin
  if not Assigned(FieldList) then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_COLLATION);
  //Expect some fields, because this is for index traverse and validation.
  L := Length(AbsFieldOffsets);
  if L = 0 then
    raise EMemDbInternalException.Create(S_ZERO_LENGTH_FIELD_LIST_COLLATING);
  SetLength(result, L);
  for i := 0 to Pred(L) do
  begin
    F := FieldList.Items[AbsFieldOffsets[i]];
    if (not Assigned(F)) or (F is TMemDeleteSentinel) then
      raise EMemDbInternalException.Create(S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION);
    FieldData := F as TMemFieldData;
    result[i]:= FieldData.FDataRec
  end;
end;

function AllFieldsZero(FieldList: TMemStreamableList;
                            const AbsFieldOffsets: TFieldOffsets): boolean;
var
  i: integer;
  ZeroRec: TMemDbFieldDataRec;
  F: TObject;
  FieldData: TMemFieldData;

begin
  if not Assigned(FieldList) then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_COLLATION);
  //Expect some fields, because this is for index traverse and validation.
  ClearUninitRec(ZeroRec);
  result := true;
  for i := 0 to Pred(Length(AbsFieldOffsets)) do
  begin
    F := FieldList.Items[AbsFieldOffsets[i]];
    if (not Assigned(F)) or (F is TMemDeleteSentinel) then
      raise EMemDbInternalException.Create(S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION);
    FieldData := F as TMemFieldData;
    ZeroRec.FieldType := FieldData.FDataRec.FieldType;
    if not DataRecsSame(ZeroRec, FieldData.FDataRec) then
    begin
      result := false;
      exit;
    end;
  end;
end;

function AnyFieldsNull(FieldList: TMemStreamableList;
                       const AbsFieldOffsets: TFieldOffsets): boolean;
var
  i: integer;
  F: TObject;
  FieldData: TMemFieldData;

begin
  if not Assigned(FieldList) then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_COLLATION);
  //Expect some fields, because this is for index traverse and validation.
  result := false;
  for i := 0 to Pred(Length(AbsFieldOffsets)) do
  begin
    F := FieldList.Items[AbsFieldOffsets[i]];
    if (not Assigned(F)) or (F is TMemDeleteSentinel) then
      raise EMemDbInternalException.Create(S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION);
    FieldData := F as TMemFieldData;
    if FieldData.FDataRec.Null then
    begin
      result := true;
      exit;
    end;
  end;
end;

function AllFieldsNull(FieldList: TMemStreamableList;
                       const AbsFieldOffsets: TFieldOffsets): boolean;
var
  i: integer;
  F: TObject;
  FieldData: TMemFieldData;

begin
  if not Assigned(FieldList) then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_COLLATION);
  //Expect some fields, because this is for index traverse and validation.
  result := true;
  for i := 0 to Pred(Length(AbsFieldOffsets)) do
  begin
    F := FieldList.Items[AbsFieldOffsets[i]];
    if (not Assigned(F)) or (F is TMemDeleteSentinel) then
      raise EMemDbInternalException.Create(S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION);
    FieldData := F as TMemFieldData;
    if not FieldData.FDataRec.Null then
    begin
      result := false;
      exit;
    end;
  end;
end;

function SearchValFieldsSame(SvRecs:TMemDbFieldDataRecs; Fields: TMemStreamableList; const FieldOffsets: TFieldOffsets): boolean;
var
  L, F: integer;
  S: TMemDBStreamable;
  Field: TMemFieldData;
begin
  result := true;
  if not (Assigned(SvRecs) and Assigned(Fields) and Assigned(FieldOffsets)) then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_SV_COMPARISON);
  L := Length(FieldOffsets);
  if (L = 0) then
    raise EMemDbInternalException.Create(S_ZERO_LENGTH_FIELD_LIST_COMPARING_SV);
  if L <> Length(SVRecs) then
    raise EMemDbInternalException.Create(S_SV_FIELD_COUNT_INCONSISTENT);
  for L := 0 to Pred(Length(SVRecs)) do
  begin
    F := FieldOffsets[L];
    if (F < 0) or (F >= Fields.Count) then
      raise EMemDbInternalException.Create(S_SV_FIELD_OFFSET_OOR);
    S := Fields[F];
    if NotAssignedOrSentinel(S) then
      raise EMemDbInternalException.Create(S_SV_FIELD_BAD);
    Field := S as TMemFieldData;
    if Field.FDataRec.FieldType <> SvRecs[L].FieldType then
      raise EMemDbInternalException.Create(S_SV_FIELDS_DIFFERENT_FORMAT);
    if not DataRecsSame(Field.FDataRec, SvRecs[L]) then
    begin
      result := false;
      exit;
    end;
  end;
end;

function SameLayoutFieldsSame(A,B: TMemStreamableList; const FieldOffsets: TFieldOffsets): boolean;
var
  L,i: integer;
  OA, OB: TMemDBStreamable;
  FA,FB: TMemFieldData;
begin
  if not (Assigned(A) and Assigned(B))  then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_COMPARISON);
  L := Length(FieldOffsets);
  if L = 0 then
    raise EMemDbInternalException.Create(S_ZERO_LENGTH_FIELD_LIST_COMPARING);
  //Happy to have list range check errors as native exceptions.
  //Field offsets does not necessarily have to cover all the fields.
  result := true;
  for i := 0 to Pred(L) do
  begin
    OA := A.Items[FieldOffsets[i]];
    OB := B.Items[FieldOffsets[i]];
    if NotAssignedOrSentinel(OA) or NotAssignedOrSentinel(OB) then
      raise EMemDbInternalException.Create(S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION);
    FA := OA as TMemFieldData;
    FB := OB as TMemFieldData;
    if not (FA.FDataRec.FieldType = FB.FDataRec.FieldType) then
      raise EMemDbInternalException.Create(S_FIELDS_DIFFERENT_FORMAT_IN_INDEX_COLLATION_1);
    if not DataRecsSame(FA.FDataRec, FB.FDataRec) then
    begin
      result := false;
      exit;
    end;
  end;
end;

function DiffLayoutFieldsSame(A: TMemStreamableList; const AOffsets: TFieldOffsets;
                              B: TMemStreamableList; const BOffsets: TFieldOffsets):boolean;
var
  LA,LB,i: integer;
  OA, OB: TMemDBStreamable;
  FA,FB: TMemFieldData;
begin
  if not (Assigned(A) and Assigned(B))  then
    raise EMemDbInternalException.Create(S_FIELD_LIST_BAD_FOR_COMPARISON);
  LA := Length(AOffsets);
  if LA = 0 then
    raise EMemDbInternalException.Create(S_ZERO_LENGTH_FIELD_LIST_COMPARING);
  LB := Length(BOffsets);
  if LA <> LB then
    raise EMemDbInternalException.Create(S_DIFF_LENGTH_FIELD_LIST_COMPARING);
  //Happy to have list range check errors as native exceptions.
  //Field offsets does not necessarily have to cover all the fields.
  result := true;
  for i := 0 to Pred(LA) do
  begin
    OA := A.Items[AOffsets[i]];
    OB := B.Items[BOffsets[i]];
    if NotAssignedOrSentinel(OA) or NotAssignedOrSentinel(OB) then
      raise EMemDbInternalException.Create(S_EMPTY_FIELD_DATA_IN_INDEX_COLLATION);
    FA := OA as TMemFieldData;
    FB := OB as TMemFieldData;
    if not (FA.FDataRec.FieldType = FB.FDataRec.FieldType) then
      raise EMemDbInternalException.Create(S_FIELDS_DIFFERENT_FORMAT_IN_INDEX_COLLATION_2);
    if not DataRecsSame(FA.FDataRec, FB.FDataRec) then
    begin
      result := false;
      exit;
    end;
  end;
end;

function FieldOffsetsSame(const A: TFieldOffsets; const B: TFieldOffsets): boolean;
var
  i: integer;
begin
  if Length(A) <> Length(B) then
  begin
    result := false;
    exit;
  end;
  for i := 0 to Pred(Length(A)) do
  begin
    if A[i] <> B[i] then
    begin
      result := false;
      exit;
    end;
  end;
  result := true;
end;

procedure ParallelInit(
  var Handlers: TParallelHandlers;
  var Refs1: TPHRefs;
  var Refs2: TPHRefs;
  var Excepts: TPHExcepts;
  var Rets: TPHRefs;
  var PCount: integer);
begin
  PCount := 0;
  SetLength(Handlers, PCount);
  SetLength(Refs1, PCount);
  SetLength(Refs2, PCount);
  SetLength(Excepts, PCount);
  SetLength(Rets, PCount);
end;

procedure ParallelAddHandler(
  Handler: TParallelHandler;
  Ref1: pointer;
  Ref2: pointer;
  var Handlers: TParallelHandlers;
  var Refs1: TPHRefs;
  var Refs2: TPHRefs;
  var Excepts: TPHExcepts;
  var Rets: TPHRefs;
  var PCount: integer);
begin
  Inc(PCount);
  SetLength(Handlers, PCount);
  SetLength(Refs1, PCount);
  SetLength(Refs2, PCount);
  SetLength(Excepts, PCount);
  SetLength(Rets, PCount);
  Handlers[Pred(PCount)] := Handler;
  Refs1[Pred(PCount)] := Ref1;
  Refs2[Pred(PCount)] := Ref2;
  Excepts[Pred(PCount)].HandledBy := nil;
  Excepts[Pred(PCount)].EClass := nil;
  Excepts[Pred(PCount)].EMsg := '';
  Excepts[Pred(PCount)].RaiseFinally := false;
  Rets[Pred(PCount)] := nil;
end;

{ TMemDBBaseAPI }

procedure TMemDBBaseAPI.SetCompatOptions(const Opts: TMemDBCompatOptions);
begin
  Self.FApiOpts := Opts;
end;

{ TMemDBGlobalAPI }

function TMemDbGlobalAPI.GetApiObject(ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBBaseAPI;
begin
  result := FInterfacedObject.GetGlobalAPIObject(FAssociatedSession, ID, RaiseIfNoAPI);
end;

destructor TMemDbGlobalAPI.Destroy;
begin
  if Assigned(FInterfacedObject) then
    FInterfacedObject.PutGlobalAPIObject(self);
  inherited;
end;

{ TMemDBTransactedAPI }

procedure TMemDBTransactedAPI.CheckWriteTransaction;
begin
  if not
    ((FAssociatedTransaction as TMemDBTransaction).Mode
     in [amWriteRWShare, amWriteExclusive]) then
    raise EMemDBAPIException.Create(S_API_TRANSACTION_IS_RO);
end;

function TMemDBTransactedAPI.GetApiObject(ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBBaseAPI;
begin
  result := FInterfacedObject.GetTransactedAPIObject(FAssociatedTransaction, ID, RaiseIfNoAPI);
end;

destructor TMemDBTransactedAPI.Destroy;
begin
  if Assigned(FInterfacedObject) then
    FInterfacedObject.PutTransactedAPIObject(self);
  inherited;
end;

{ TMemDBAPIInterfacedObject }

constructor TMemDBAPIInterfacedObject.Create;
begin
  FAPIObjects := TList.Create;
  FAPIListLock := TCriticalSection.Create;
  inherited;
end;

destructor TMemDBAPIInterfacedObject.Destroy;
begin
  Assert((not Assigned(FApiObjects)) or (FAPIObjects.Count = 0));
  FAPIObjects.Free;
  FAPIListLock.Free;
  inherited;
end;

procedure TMemDBAPIInterfacedObject.DoAddRefForApi;
begin
  if Assigned(FOnAddRefForApi) then
    FOnAddRefForApi(self);
end;

procedure TMemDBAPIInterfacedObject.DoReleaseForApi;
begin
  if Assigned(FOnReleaseForApi) then
    FOnReleaseForApi(self);
end;

function TMemDBAPIInterfacedObject.DoTransactedAPIObjectRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
begin
  if Assigned(FTransactedAPIObjectRequest) then
    result := FTransactedAPIObjectRequest(Transaction, ID)
  else
    result := nil;
end;

function TMemDbAPiInterfacedObject.DoGlobalAPIObjectRequest(Session: TObject; ID: TMemDBAPIID): TMemDBGlobalAPI;
begin
  if Assigned(FGlobalAPIObjectRequest) then
    result := FGlobalAPIObjectRequest(Session, ID)
  else
    result := nil;
end;

function TMemDBAPIInterfacedObject.GetTransactedAPIObject(Transaction: TObject; ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBTransactedAPI;
var
  DoAddRef: boolean;
begin
  DoAddRef := false;
  FAPIListLock.Acquire;
  try
    result := DoTransactedAPIObjectRequest(Transaction, ID);
    if Assigned(result) then
    begin
      result.FAssociatedTransaction := Transaction;
      result.FInterfacedObject := self;
      DoAddRef := FAPIObjects.Count = 0;
      FAPIObjects.Add(result);
      try
        if Assigned(Transaction) then
          (Transaction as TMemDbTransaction).RegisterCreatedApi(result);
      except
        FAPIObjects.Remove(result);
        result.FAssociatedTransaction := nil;
        result.FInterfacedObject := nil;
        result.Free;
        raise;
      end;
    end
    else
    begin
      if RaiseIfNoAPI then
        raise EMemDBAPIException.Create(S_API_NO_SUCH_API_OBJECT);
    end;
  finally
    FAPIListLock.Release;
  end;
  //This window is OK if other references exist on interfaced, which they should.
  if DoAddRef then
    DoAddRefForApi;
end;

function TMemDBAPIInterfacedObject.GetGlobalAPIObject(Session: TObject; ID: TMemDBAPIId; RaiseIfNoAPI: boolean = true): TMemDBGlobalAPI;
var
  DoAddRef: boolean;
begin
  DoAddRef := false;
  FAPIListLock.Acquire;
  try
    result := DoGlobalAPIObjectRequest(Session, ID);
    if Assigned(result) then
    begin
      result.FAssociatedSession := Session;
      result.FInterfacedObject := self;
      DoAddRef := FAPIObjects.Count = 0;
      FAPIObjects.Add(result);
      try
        if Assigned(Session) then
          (Session as TMemDBSession).RegisterCreatedApi(result);
      except
        FAPIObjects.Remove(result);
        result.FAssociatedSession := nil;
        result.FInterfacedObject := nil;
        result.Free;
        raise;
      end;
    end
    else
    begin
      if RaiseIfNoAPI then
        raise EMemDBAPIException.Create(S_API_NO_SUCH_API_OBJECT);
    end;
  finally
    FAPIListLock.Release;
  end;
  //This window is OK if other references exist on interfaced, which they should.
  if DoAddRef then
    DoAddRefForApi;
end;

procedure TMemDBAPIInterfacedObject.PutTransactedAPIObject(API:TMemDBTransactedAPI);
var
  Idx: integer;
  DoRelease: boolean;
begin
  FAPIListLock.Acquire;
  try
    Assert(Assigned(API));
    Assert(API.FInterfacedObject = self);
    Idx := FAPIObjects.IndexOf(API);
    Assert(Idx >= 0);
    FAPIObjects.Delete(Idx);
    if Assigned(API.FAssociatedTransaction) then
      (API.FAssociatedTransaction as TMemDBTransaction).DeregisterCreatedApi(API);
    DoRelease := FAPIObjects.Count = 0;
  finally
    FAPIListLock.Release;
  end;
  if DoRelease then
    DoReleaseForApi;
end;

procedure TMemDBAPIInterfacedObject.PutGlobalAPIObject(API: TMemDbGlobalAPI);
var
  Idx: integer;
  DoRelease: boolean;
begin
  FAPIListLock.Acquire;
  try
    Assert(Assigned(API));
    Assert(API.FInterfacedObject = self);
    Idx := FAPIObjects.IndexOf(API);
    Assert(Idx >= 0);
    FAPIObjects.Delete(Idx);
    if Assigned(API.FAssociatedSession) then
      (API.FAssociatedSession as TMemDBSession).DeregisterCreatedAPI(API);
    DoRelease := FAPIObjects.Count = 0;
  finally
    FAPIListLock.Release;
  end;
  if DoRelease then
    DoReleaseForApi;
end;

{ TMemDBCursor }

procedure TMemDBCursor.SetPinned;
begin
  FPinned := true;
end;

procedure TMemDBCursor.SetFields(const Tid: TTransactionId;
                                NewRow: TMemDBRow;
                                INode: TMemDBIndexLeafGeneric;
                                Index: TMemDBIndexGeneric;
                                Inc: TMemAPIPosition;
                                TidLocal: TTidLocal);
var
  AnyData: boolean;
begin
  AnyData := (Tid <> TTransactionId.Empty) or
    Assigned(NewRow) or
    Assigned(INode) or
    Assigned(Index) or
    Assigned(TidLocal);
  if AnyData then
  begin
    Assert(FPinTid = TTransactionId.Empty);
    Assert(not Assigned(FRow));
    Assert(not Assigned(FIterInode));
    Assert(not Assigned(FIterIndex));
    Assert(not Assigned(FTidLocal));
  end;
  //Release old fields.
  if Assigned(FRow) and FPinned then
    FRow.UnPinCursor(FPinTid);
  FIterINode.Release;
  //Add new fields.
  self.FRow := NewRow;
  self.FPinTid := tid;
  self.FIterIndex := Index;
  self.FIterInode := INode.AddRef as TMemDbIndexLeaf;
  self.FIterInc := Inc;
  self.FTidLocal := TidLocal;
end;

procedure TMemDBCursor.SetIterInc(Inc: TMemAPIPosition);
begin
  FIterInc := Inc;
end;


destructor TMemDbCursor.Destroy;
begin
  SetFields(TTransactionId.Empty, nil, nil, nil, ptInvalid, nil);
  inherited;
end;

{ TMemDBEntity }

constructor TMemDBEntity.Create;
begin
  inherited;
  FInterfaced := TMemDBAPIInterfacedObject.Create;
  FInterfaced.FTransactedAPIObjectRequest := HandleInterfacedObjRequest;
  FInterfaced.FGlobalAPIOBjectRequest := nil; //No non-transacted interfaces here.
  FInterfaced.FOnAddRefForApI := HandleAddRefForAPI;
  FInterfaced.FOnReleaseForAPI := HandleReleaseForAPI;
  FInterfaced.FParent := Self;
  FProxy := TMemDBEntityProxy.Create;
  FProxy.Proxy := self;
end;

destructor TMemDBEntity.Destroy;
begin
  if Assigned(FParentDB) then
  begin
    FParentDB.FEntityLock.Acquire;
    try
      DLListRemoveObj(@FProxy.FSiblings);
    finally
      FParentDB.FEntityLock.Release;
    end;
  end;
  FInterfaced.Free;
  //Proxy is always freeing us, teardown refs or no.
  inherited;
end;

function TMemDBEntity.HandleInterfacedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
begin
  result := nil;
end;

procedure TMemDBEntity.HandleAddRefForAPI(Sender: TObject);
begin
  Assert(Sender = FInterfaced);
  Assert(Assigned(FProxy));
  FProxy.AddRef;
end;

procedure TMemDBEntity.HandleReleaseForAPI(Sender: TObject);
begin
  Assert(Sender = FInterfaced);
  Assert(Assigned(FProxy));
  FProxy.Release;
end;

procedure TMemDBEntity.MetadataDCPHandle(Sender: TObject; const Update:TReferenceUpdate);
begin
  Assert(Sender = FMetadata);
  Assert(Assigned(FProxy));
  if Update.Pre <> Update.Post then
  begin
    if Update.Post then
      FProxy.AddRef
    else
      FProxy.Release; //Release from list finally when destroyed.
  end;
end;

procedure TMemDBEntity.StartTransaction(const Tid: TTransactionId; Ctxt: TTXLocalContext);
begin
  inherited;
  FMetadata.PinCurrent(Tid, pinEvolve);
end;

procedure TMemDBEntity.SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint);
begin
  //NOP.
end;

procedure TMemDBEntity.Prepare(const Tid: TTransactionId; Opts:TOptimizeSet; FromScratch: boolean; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
begin
  //NOP.
end;

procedure TMemDBEntity.PreCommit(const TId: TTransactionId; Phase:TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
begin
  inherited;
  FMetadata.PreCommit(Tid, Phase, Opts, Compat, Ctxt);
  //Do not absolutely require atomic here.
  //Let tables / keys decide whether OK to proceed with metadata
  //changed behind our back.
end;

procedure TMemDBEntity.Commit(const TId: TTransactionId; Phase:TMemDBCommitPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext);
begin
  inherited;
  if Phase = ccpMetaIndex then
    FMetadata.Commit(Tid, Phase, Opts, Ctxt);
end;

procedure TMemDBEntity.Rollback(const TId: TTransactionId; Phase: TMemDBRollbackPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext);
begin
  inherited;
  if Phase = rbpMetaRollback then
    FMetadata.Rollback(Tid, Phase, Opts, Ctxt);
end;

procedure TMemDBEntity.Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean);
begin
  Assert(Assigned(Parent));
  Assert(Parent is TMemDBDatabasePersistent);
  FParentDB := Parent as TMemDBDatabasePersistent;

  FParentDB.FEntityLock.Acquire;
  try
    DLListInsertTail(@FParentDB.FEntityList, @FProxy.FSiblings);
  finally
    FParentDB.FEntityLock.Release;
  end;

  FMetadata.Init(Tid, self, Name, DSName);
end;

{ TTidLocal }

function TTidLocal.META_FieldByName(selType: TABSelType; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemFieldDef;
var
  MC: TMemDbStreamable;
  bufSel: TABSelType;
begin
  MC := nil;
  case selType of
    abCurrent: MC := self.META_PinCurrent(PinReason);
    abNext: MC := self.META_GetNext;
    abLatest: MC := self.META_GetPinLatest(bufSel, PinReason);
  else
    Assert(false);
  end;
  if AssignedNotSentinel(MC) then
    result := FieldByNameInt(MC as TMemTableMetadataItem, Name, AbsIndex)
  else
  begin
    result := nil;
    AbsIndex := -1;
  end;
end;

function TTidLocal.META_FieldsByNames(selType: TABSelType; const Names: TMDBFieldNames; var AbsIdxs: TFieldOffsets; PinReason: TPinReason): TMemFieldDefs;
var
  MC: TMemDbStreamable;
  bufSel: TABSelType;
begin
  MC := nil;
  case selType of
    abCurrent: MC := self.META_PinCurrent(PinReason);
    abNext: MC := self.META_GetNext;
    abLatest: MC := self.META_GetPinLatest(bufSel, PinReason);
  else
    Assert(false);
  end;
  if AssignedNotSentinel(MC) then
    result := FieldsByNamesInt(MC as TMemTableMetadataItem, Names, AbsIdxs)
  else
  begin
    SetLength(result, 0);
    SetLength(AbsIdxs, 0);
  end;
end;

function TTidLocal.META_IndexByName(selType: TABSelType; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemIndexDef;
var
  MC: TMemDbStreamable;
  bufSel: TABSelType;
begin
  MC := nil;
  case selType of
    abCurrent: MC := self.META_PinCurrent(PinReason);
    abNext: MC := self.META_GetNext;
    abLatest: MC := self.META_GetPinLatest(bufSel, PinReason);
  else
    Assert(false);
  end;
  if AssignedNotSentinel(MC) then
    result := IndexByNameInt(MC as TMemTableMetadataItem, Name, AbsIndex)
  else
  begin
    result := nil;
    AbsIndex := -1;
  end;
end;

procedure TTidLocal.META_CurIndexDefToFieldDefs(IndexDef: TMemIndexDef; var FieldDefs: TMemFieldDefs; var FieldAbsIdxs: TFieldOffsets);
begin
  Assert(Assigned(IndexDef));
  Assert(IndexDef.FieldNameCount > 0);
  FieldDefs := META_FieldsByNames(abLatest, IndexDef.FieldArray, FieldAbsIdxs, PinEvolve);
end;

function TTidLocal.META_CurFieldDefList: TMemStreamableList;
var
  CB: TMemDBStreamable;
  CurMetadata: TMemTableMetadataItem;
begin
  CB := META_PinCurrent(pinEvolve);
  if NotAssignedOrSentinel(CB) then
    raise EMemDBAPIException.Create(S_API_TABLE_METADATA_NOT_COMMITED);
  CurMetadata := CB as TMemTableMetadataItem;
  result := CurMetadata.FieldDefs;
end;

procedure TTidLocal.InvalidateCachedCur;
begin
  if not FCacheReenter then
  begin
    FCachedCur.Release;
    FCachedCur := nil;
    FCachedCurValid := false;
  end;
  inherited;
end;

procedure TTidLocal.InvalidateCachedNxtTid;
begin
  if not FCacheReenter then
  begin
    FCachedNxt.Release;
    FCachedNxt := nil;
    FCachedNxtValid := false;
  end;
  inherited;
end;

//Caching here to enable user and other API functions to avoid taking spinlocks
//multiple times for each row processed.

function TTidLocal.META_PinCurrent(Reason: TPinReason): TMemDBStreamable;
begin
  FCacheReenter := true;
  try
    if FCachedCurValid and (Reason <> PinFinalCheck) then
    begin
      result := FCachedCur;
{$IFDEF CHECK_META_CACHING}
      Assert(result = FParentTable.FMetadata.PinCurrent(self.FTid, Reason));
{$ENDIF}
    end
    else
    begin
      result := FParentTable.FMetadata.PinCurrent(self.FTid, Reason);
      FCachedCur.Release;
{$IFDEF CHECK_META_CACHING}
      FCachedCur := result.AddRef as TMemDBStreamable;
{$ELSE}
      FCachedCur := TMemDBStreamable.DeepClone(result);
{$ENDIF}
      FCachedCurValid := true;
    end;
  finally
    FCacheReenter := false;
  end;
end;

function TTidLocal.META_GetNext: TMemDBStreamable;
begin
  FCacheReenter := true;
  try
    if FCachedNxtValid then
    begin
      result := FCachedNxt;
{$IFDEF CHECK_META_CACHING}
      Assert(result = FParentTable.FMetadata.GetNext(self.FTid));
{$ENDIF}
    end
    else
    begin
      result := FParentTable.FMetadata.GetNext(self.FTid);
      FCachedNxt.Release;
{$IFDEF CHECK_META_CACHING}
      FCachedNxt := result.AddRef as TMemDBStreamable;
{$ELSE}
      FCachedNxt := TMemDBStreamable.DeepClone(result);
{$ENDIF}
      FCachedNxtValid := true;
    end;
  finally
    FCacheReenter := false;
  end;
end;

function TTidLocal.META_GetPinLatest(var BufSelected: TAbSelType;
                           Reason: TPinReason): TMemDBStreamable;
var
  LBufSel:TAbSelType;
begin
  FCacheReenter := true;
  try
    if FCachedCurValid and FCachedNxtValid and (Reason <> PinFinalCheck) then
    begin
      //Not going to try to do clever stuff when only one of the flags is valid.
      if Assigned(FCachedNxt) then
      begin
        result := FCachedNxt;
        LBufSel := abNext;
      end
      else
      begin
        result := FCachedCur;
        LBufSel := abCurrent;
      end;
{$IFDEF CHECK_META_CACHING}
      Assert(result = FParentTable.FMetadata.GetPinLatest(Self.FTid, BufSelected, Reason));
      Assert(BufSelected = LBufSel);
{$ENDIF}
      BufSelected := LBufSel;
    end
    else
    begin
      result := FParentTable.FMetadata.GetPinLatest(Self.FTid, BufSelected, Reason);
      case BufSelected of
        abCurrent: begin
          if FCachedCurValid then
          begin
{$IFDEF CHECK_META_CACHING}
            Assert(result = FCachedCur)
{$ENDIF}
          end
          else
          begin
            FCachedCur.Release;
{$IFDEF CHECK_META_CACHING}
            FCachedCur := result.AddRef as TMemDBStreamable;
{$ELSE}
            FCachedCur := TMemDBStreamable.DeepClone(result);
{$ENDIF}
            FCachedCurValid := true;
          end;
        end;
        abNext: begin
          if FCachedNxtValid then
          begin
{$IFDEF CHECK_META_CACHING}
            Assert(result = FCachedNxt)
{$ENDIF}
          end
          else
          begin
            FCachedNxt.Release;
{$IFDEF CHECK_META_CACHING}
            FCachedNxt := result.AddRef as TMemDBStreamable;
{$ELSE}
            FCachedNxt := TMemDBStreamable.DeepClone(result);
{$ENDIF}
            FCachedNxtValid := true;
          end;
        end;
        abLatest: Assert(false);
      end;
    end;
  finally
    FCacheReEnter := false;
  end;
end;

procedure TTidLocal.HandleHelperChangeRequest(Sender: TObject);
begin
  FParentTable.FMetadata.RequestChange(FTid, ilReadRepeatable);
  UpdateNHelpers;
  //Cache clearing done by metadata override func.
end;

procedure TTidLocal.UpdateLayout(PinReason: TPinReason);
begin
  UpdateNHelpers;
  DimensionChangesets(PinReason);
  ReGenChangesets(PinReason);
end;

procedure TTidLocal.InitialUpdate;
var
  M: TMemDbStreamable;
  i: integer;
  MasterIndex: TMemDBIndex;
  CC: TMemTableMetadataItem;
begin
  M := FParentTable.FMetadata.PinCurrent(FTid, pinEvolve);
  if Assigned(M) then
  begin
    Assert(FLocalIndexCopies.Count = 0);
    for i := 0 to Pred(FParentTable.FMasterIndexes.Count) do
    begin
      MasterIndex := FParentTable.FMasterIndexes.Items[i] as TMemDBIndex;
      Assert(Assigned(MasterIndex));
      FLocalIndexCopies.AddNoRef(MasterIndex.Clone(FTid));
    end;
    if Assigned(FParentTable.FMasterInternalIndex) then
      FInternalIndexCopy := FParentTable.FMasterInternalIndex.Clone(FTid) as TMemDBIndexInternal
    else
      FInternalIndexCopy := nil;
  end;
  Assert(not Assigned(FTmpDeleting));

  if AssignedNotSentinel(M) then
  begin
    CC := M as TMemTableMetadataItem;
    FFieldHelper.List[abCurrent] := CC.FieldDefs;
    FIndexHelper.List[abCurrent] := CC.IndexDefs;
  end
  else
  begin
    FFieldHelper.List[abCurrent] := FEmptyList;
    FIndexHelper.List[abCurrent] := FEmptyList;
  end;
  UpdateNHelpers;
end;

procedure TTidLocal.UpdateNHelpers;
var
  NC: TMemDBStreamable;
  MI: TMemTableMetadataItem;
begin
  NC := FParentTable.FMetadata.GetNext(FTid);

  if AssignedNotSentinel(NC) then
  begin
    MI := NC as TMemTableMetadataItem;
    FFieldHelper.List[abNext] := MI.FieldDefs;
    FIndexHelper.List[abNext] := MI.IndexDefs;
  end
  else
  begin
    FFieldHelper.List[abNext] := FEmptyList;
    FIndexHelper.List[abNext] := FEmptyList;
  end;
end;

procedure TTidLocal.DimensionChangesets(PinReason: TPinReason);
var
  i: integer;
  CC, NC: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
begin
  CC := FParentTable.FMetadata.PinCurrent(FTid, PinReason);
  NC := FParentTable.FMetadata.GetNext(FTid);
  FParentTable.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);

  if Null then
  begin
    SetLength(FFieldChangesets, 0);
    SetLength(FIndexChangesets, 0);
  end
  else if Added or Changed then
  begin
    //Next list has delete sentinels at this point.
    SetLength(FFieldChangesets, FFieldHelper.FNextList.Count);
    SetLength(FIndexChangesets, FIndexHelper.FNextList.Count);
  end
  else if Deleted then
  begin
    //Next list likely to be empty, so current lists here.
    SetLength(FFieldChangesets, FFieldHelper.FCurrentList.Count);
    SetLength(FIndexChangesets, FIndexHelper.FCurrentList.Count);
  end
  else
  begin
    //Nothing changed.
    SetLength(FFieldChangesets, 0);
    SetLength(FIndexChangesets, 0);
  end;

  for i := 0 to Pred(Length(FFieldChangesets)) do
      FFieldChangesets[i] := [];
  for i := 0 to Pred(Length(FIndexChangesets)) do
      FIndexChangesets[i] := [];
end;

procedure TTidLocal.ReGenChangesets(PinReason: TPinReason);
var
  CCs, NCs: TMemDBStreamable;
  CC, NC: TMemTableMetadataItem;
  CCFieldCount, CCINdexCount, NCFieldCount, NCIndexCount: integer;
  i, j, NDIndex: integer;
  FieldDef1, FieldDef2: TMemFieldDef;
  IndexDef1, IndexDef2: TMemIndexDef;
  ff: integer; //Field number in index.

  AbsIndexes1, AbsIndexes2: TFieldOffsets;
  FieldDefs1, FieldDefs2: TMemFieldDefs;
  selCurrent, selNext: TBufSelector;
  MetaAdded, MetaChanged, MetaDeleted, MetaNull: boolean;

begin
  //Get metadata complete with delete sentinels for internal index determination.
  CCs := FParentTable.FMetadata.PinCurrent(FTid, PinReason);
  NCs := FParentTable.FMetadata.GetNext(FTid);
  FParentTable.ChangeFlagsFromPinned(CCs,NCs, MetaAdded, MetaChanged, MetaDeleted, MetaNull);
  Assert(not (MetaAdded and MetaDeleted));
  if MetaAdded then
    FInternalIndexChangeset := [ictAdded]
  else if MetaDeleted then
    FInternalIndexChangeset := [ictDeleted]
  else
    FInternalIndexChangeset := [];

  //Now get the "Sanitised" copy without delete sentinels.
  FParentTable.GetCurrNxtMetaCopiesEx(FTid, CC, NC, CCFieldCount, CCIndexCount, NCFieldCount, NCIndexCount, PinReason);

  //Expect NCFieldCount to be >= CCFieldCount or 0.
  if not ((NCFieldCount >= CCFieldCount) or (NCFieldCount = 0)) then
    raise EMemDbInternalException.Create(S_INTERNAL_REGEN_CHANGESETS);

  //Fields: Check definitions in new copy (if there are some).
  NDIndex := 0;
  for i := 0 to Pred(NCFieldCount) do
  begin
    //check unique field names.
    if not (Assigned(NC.FieldDefs.Items[i])) then
      raise EMemDbConsistencyException.Create(S_MISSING_FIELD_DEF);
    if not (NC.FieldDefs.Items[i] is TMemDeleteSentinel)  then
    begin
      FieldDef1 := NC.FieldDefs.Items[i] as TMemFieldDef;
      if FieldDef1.FieldName = '' then
        raise EMemDBConsistencyException.Create(S_FIELD_NAME_EMPTY);
      for j := Succ(i) to Pred(NCFieldCount) do
      begin
        if not (Assigned(NC.FieldDefs.Items[j])) then
          raise EMemDbConsistencyException.Create(S_MISSING_FIELD_DEF);
        if not (NC.FieldDefs.Items[j] is TMemDeleteSentinel)  then
        begin
          FieldDef2 := NC.FieldDefs.Items[j] as TMemFieldDef;
          if FieldDef1.FieldName = FieldDef2.FieldName then
            raise EMemDBConsistencyException.Create(S_DUP_FIELD_NAMES);
        end;
      end;
      //check field numbering correct with respect to deleted fields.
      if FieldDef1.FieldIndex <> NDIndex then
        raise EMemDBInternalException.Create(S_BAD_FIELD_INDEX);
      Assert(FFieldHelper.NdIndexToRawIndex(NDIndex) = i);
      Assert(FFieldHelper.RawIndexToNdIndex(i) = NDIndex);
      Inc(NDIndex);
    end;
  end;

  if not ((NCIndexCount >= CCIndexCount) or (NCIndexCount = 0)) then
    raise EMemDbInternalException.Create(S_INTERNAL_REGEN_CHANGESETS);

  //Indexes: Check definitions in new copy (if there are some).
  NDIndex := 0;
  for i := 0 to Pred(NCIndexCount) do
  begin
    if not (Assigned(NC.IndexDefs.Items[i])) then
      raise EMemDbConsistencyException.Create(S_MISSING_INDEX_DEF);
    if not (NC.IndexDefs.Items[i] is TMemDeleteSentinel) then
    begin
      IndexDef1:= NC.IndexDefs.Items[i] as TMemIndexDef;
      if IndexDef1.IndexName = '' then
        raise EMemDBConsistencyException.Create(S_INDEX_NAME_EMPTY);
      if IndexDef1.FieldNameCount = 0 then
        raise EMemDBConsistencyException.Create(S_NO_FIELDS_IN_INDEX);
      for ff := 0 to Pred(IndexDef1.FieldNameCount) do
      begin
        if IndexDef1.FieldNames[ff] = '' then
          raise EMemDBConsistencyException.Create(S_FIELD_NAME_EMPTY);
      end;
      for j := Succ(i) to Pred(NCIndexCount) do
      begin
        //Check unique index names.
        if not (Assigned(NC.IndexDefs.Items[j])) then
          raise EMemDbConsistencyException.Create(S_MISSING_INDEX_DEF);
        if not (NC.IndexDefs.Items[j] is TMemDeleteSentinel) then
        begin
          IndexDef2 := NC.IndexDefs.Items[j] as TMemIndexDef;
          if IndexDef1.IndexName = IndexDef2.IndexName then
            raise EMemDBConsistencyException.Create(S_DUP_INDEX_NAMES);
        end;
      end;
      //Indexes not numbered, might reconsider with foreign keys.
      Assert(FIndexHelper.NdIndexToRawIndex(NDIndex) = i);
      Assert(FIndexHelper.RawIndexToNdIndex(i) = NDIndex);
      Inc(NDIndex);
    end;
  end;

  //Check expected length of changeset arrays.
  if NCFieldCount = 0 then
  begin
    //Deleted or no change.
    if not ((Length(FFieldChangesets) = CCFieldCount)
      or (Length(FFieldChangesets) = 0)) then
      raise EMemDbInternalException.Create(S_INTERNAL_REGEN_CHANGESETS);
  end
  else
  begin
    //Added or changed.
    if Length(FFieldChangesets) <> NCFieldCount then
      raise EMemDbInternalException.Create(S_INTERNAL_REGEN_CHANGESETS);
  end;

  //Fields: Comparitive for changeset, and fill out *all* items
  //in field changesets, even for things like table deleted case.
  for i := 0 to Pred(Length(FFieldChangesets)) do
  begin
    if i < NCFieldCount then
    begin
      Assert(Assigned(NC.FieldDefs.Items[i]));
      if not (NC.FieldDefs.Items[i] is TMemDeleteSentinel) then
      begin
        FieldDef2 := NC.FieldDefs.Items[i] as TMemFieldDef;
        //Don't need to check against any other metadata at present time.
        if i < CCFieldCount then //Not an added field.
        begin
          if NotAssignedOrSentinel(CC.FieldDefs.Items[i]) then
            raise EMemDBInternalException.Create(S_PRE_COMMIT_CHECK_INTERNAL);
          FieldDef1 := CC.FieldDefs.Items[i] as TMemFieldDef;
          if FieldDef1.FieldType <> FieldDef2.FieldType then
            raise EMemDbInternalException.Create(S_FIELD_CHANGED_TYPE);
          // if FieldDef1.FieldName <> FieldDef2.FieldName then
          // Fields can be renamed without any extra lower
          // level processing being required.
          if FieldDef1.FieldIndex <> FieldDef2.FieldIndex then
            Include(FFieldChangesets[i], fctChangedFieldNumber);
        end
        else
          FFieldChangesets[i] := [fctAdded];
      end
      else
        FFieldChangesets[i] := [fctDeleted]; //One individually deleted.
    end
    else
      FFieldChangesets[i] := [fctDeleted]; //All deleted.
  end;

  //Indexes: Comparitive for changeset, and fill out *all* items
  //in index changesets, even for things like table deleted case.

  //Check expected length of changeset arrays.
  if NCIndexCount = 0 then
  begin
    //Deleted or no change.
    if not ((Length(FIndexChangesets) = CCIndexCount)
      or (Length(FIndexChangesets) = 0)) then
      raise EMemDbInternalException.Create(S_INTERNAL_REGEN_CHANGESETS);
  end
  else
  begin
    //Added or changed.
    if Length(FIndexChangesets) <> NCIndexCount then
      raise EMemDbInternalException.Create(S_INTERNAL_REGEN_CHANGESETS);
  end;

  selCurrent := MakeCurrentBufSelector(FTid);
  selNext := MakeNextBufSelector(FTid);

  for i := 0 to Pred(Length(FIndexChangesets)) do
  begin
    if i < NCIndexCount then
    begin
      Assert(Assigned(NC.IndexDefs.Items[i]));
      if not (NC.IndexDefs.Items[i] is TMemDeleteSentinel) then //Not a deleted index.
      begin
        IndexDef1:= NC.IndexDefs.Items[i] as TMemIndexDef;
        if i < CCIndexCount then //Not an added index.
        begin
          if NotAssignedOrSentinel(CC.IndexDefs.Items[i]) then
            raise EMemDBInternalException.Create(S_PRE_COMMIT_CHECK_INTERNAL);
          IndexDef2 := CC.IndexDefs.Items[i] as TMemIndexDef;
          // if IndexDef1.IndexName <> IndexDef2.IndexName then
          // Indexes are allowed to change name without any extra
          // lower level processing being required.
          if IndexDef1.IndexAttrs <> IndexDef2.IndexAttrs then
            raise EMemDbInternalException.Create(S_INDEX_CHANGED_ATTRS);

          //Check indexes reference same underlying field:
          //Same abs position in array for field index,
          //and also, field number change is same for field, and index.
          FieldDefs1 := FParentTable.FieldsByNames(selNext, IndexDef1.FieldArray, AbsIndexes1, PinReason);
          FieldDefs2 := FParentTable.FieldsByNames(selCurrent, IndexDef2.FieldArray, AbsIndexes2, PinReason);

          if not ((Length(FieldDefs1) > 0) // i < NCIndexCount
            and (Length(FieldDefs2) > 0) // i < CCIndexCount
            and (Length(FieldDefs1) = Length(AbsIndexes1))
            and (Length(FieldDefs2) = Length(AbsIndexes2))) then
              raise EMemDbInternalException.Create(S_INDEX_FIELD_COUNTS_BAD_1);

          if Length(FieldDefs1) <> Length(FieldDefs2) then
            raise EMemDbConsistencyException.Create(S_INDEX_FIELD_COUNT_SHOULD_BE_CONSTANT);
          for ff := 0 to Pred(Length(FieldDefs1)) do
          begin
            //Check fields looked up by name are good.
            if not (Assigned(FieldDefs1[ff]) and Assigned(FieldDefs2[ff])) then
              raise EMemDBConsistencyException.Create(S_INDEX_DOES_NOT_REFERENCE_FIELD);
            //Check same underlying fields.
            if AbsIndexes1[ff] <> AbsIndexes2[ff] then
              raise EMemDbConsistencyException.Create(S_INDEX_UNDERLYING_FIELD_CHANGED);
            //Check field indexes for index are ok.
            if FieldDefs1[ff].FieldType <> FieldDefs2[ff].FieldType then
              raise EMemDBConsistencyException.Create(S_INDEXED_FIELD_CHANGED_TYPE);

            //Check indexed fields in correct locations,
            //(should have been verified by field number checking above).
            if not ((FieldDefs2[ff].FieldIndex = AbsIndexes2[ff]) //Current copy no delete sentinels
              and (FFieldHelper.NdIndexToRawIndex(FieldDefs1[ff].FieldIndex) = AbsIndexes1[ff])) then //Next copy sentinels agree.
              raise EMemDbInternalException.Create(S_INDEX_REARRANGE_BAD);

            if FieldDefs1[ff].FieldIndex <> FieldDefs2[ff].FieldIndex then
              Include(FIndexChangesets[i], ictChangedFieldNumber);
          end;
        end
        else
        begin
          FieldDefs1 := FParentTable.FieldsByNames(selNext, IndexDef1.FieldArray, AbsIndexes1, PinReason);

          if not ((Length(FieldDefs1) > 0) // i < NCIndexCount
            and (Length(FieldDefs1) = Length(AbsIndexes1))) then
            raise EMemDbInternalException.Create(S_INDEX_FIELD_COUNTS_BAD_2);

          for ff := 0 to Pred(Length(FieldDefs1)) do
          begin
            if not Assigned(FieldDefs1[ff]) then
              raise EMemDBConsistencyException.Create(S_INDEX_DOES_NOT_REFERENCE_FIELD);
            if not (FieldDefs1[ff].FieldType in IndexableFieldTypes) then
              raise EMemDBConsistencyException.Create(S_INDEX_BAD_FIELD_TYPE);
          end;
          FIndexChangesets[i] := [ictAdded];
        end;
      end
      else
        FIndexChangesets[i] := [ictDeleted]; //One deleted.
    end
    else
      FIndexChangesets[i] := [ictDeleted]; //All deleted.
  end;

  FIndexingChangeRequired := false;
  FLayoutChangeRequired := false;
  for i := 0 to Pred(Length(FIndexChangesets)) do
    if (FIndexChangesets[i] * [ictAdded, ictDeleted, ictChangedFieldNumber])
      <> [] then
      FIndexingChangeRequired := true;

  if FInternalIndexChangeset <> [] then
      FIndexingChangeRequired := true;

  for i := 0 to Pred(Length(FFieldChangesets)) do
    if (FFieldChangesets[i] * [fctAdded, fctDeleted, fctChangedFieldNumber])
      <> [] then
      FLayoutChangeRequired := true;
end;


procedure TTidLocal.AdjustTableStructureForMetadata;
var
  RNxt: TMemDbStreamable;
  CC, NC: TMemTableMetadataItem;
  RC: TMemDBStreamable;
  Row: TMemDBRow;
  IRec: TItemRec;
  Delete: boolean;
  CCFieldCount: integer;
  i: integer;
  FieldData: TMemFieldData;
  RowFields: TMemRowFields;
  NxtFieldDef, CurFieldDef: TMemFieldDef;

begin
  RNxt := FParentTable.FMetadata.GetNext(FTid);
  Assert(Assigned(RNxt));
  Delete := (RNxt is TMemDeleteSentinel);
  if not Delete then
  begin
    FParentTable.GetCurrNxtMetaCopies(FTid, CC, NC, pinEvolve);
    Assert(Assigned(NC));
    Delete := NC.FieldDefs.Count = 0;
  end;

  //AllRowProhibit serialised against DB commit lock to prevent all
  //possible races - lock is against all changes since previous commit.
  FParentTable.FParentDB.CommitLock.Acquire;
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Inc(DbgUnderCommitLock);
{$ENDIF}
  try
    if not FParentTable.AddAllRowProhibitForTableMod(FTid) then
      exit;
  finally
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
    Dec(DbgUnderCommitLock);
{$ENDIF}
    FParentTable.FParentDB.CommitLock.Release;
  end;

  //TODO - We have the row addition lock, so we can do this in batches
  //without holding the master row lock for all of it.
  FParentTable.FMasterRowLock.Acquire;
  try
    try
      //NB. If/when traveral locks work, IRec is valid between master lock acquisitions.
      IRec := FParentTable.FMasterRowList.GetAnItem;
      while Assigned(IRec) do
      begin
        Row := IRec.Item as TMemDBRow;
        //If can pin current, then not a NULL row,
        //other race conditions handled by PreCommit.
        RC := Row.PinCurrent(FTid, pinEvolve);
        if Assigned(RC) then
        begin
          if Delete then
            Row.Delete(FTid, ilReadRepeatable)
          else
          begin
            //No guarantee other format changes aren't going on at the same time.

            //Basic format checks so algorithm doesnt die, but
            //"formal" consistency check is done with Tid comparison,
            //which will catch races one way round or another.
            if not Row.CheckFormatAgainstMeta(FTid, abCurrent, CC, pinEvolve) then
              raise EMemDBConcurrencyException.Create(S_TABLE_ADJUST_CONCURRENCY_CONFLICT);

            Row.RequestChange(FTid, ilReadRepeatable);

            //Catch previous abortive attempts to change structure.
            //Expect next copy to be same as current copy, and pass such tests...
            if not Row.CheckFormatAgainstMeta(FTid, abNext, CC, pinEvolve) then
              raise EMemDBConcurrencyException.Create(S_TABLE_ADJUST_REPEAT_FAILED);

            RowFields := Row.GetNext(FTid) as TMemRowFields;
            RowFields.Sparse := true;

            Assert(Assigned(NC));
            if NotAssignedOrSentinel(CC) then
              CCFieldCount := 0
            else
              CCFieldCount := CC.FieldDefs.Count;

            for i := 0 to Pred(NC.FieldDefs.Count) do
            begin
              //No delete sentinels in current or next at the moment....
              if i < CCFieldCount then
                FieldData := RowFields.Items[i] as TMemFieldData
              else
                FieldData := nil;

              if (NC.FieldDefs.Items[i]) is TMemDeleteSentinel then
                NxtFieldDef := nil
              else
                NxtFieldDef := NC.FieldDefs.Items[i] as TMemFieldDef;

              if i < CCFieldCount then
              begin
                Assert(not (CC.FieldDefs.Items[i] is TMemDeleteSentinel));
                CurFieldDef := CC.FieldDefs.Items[i] as TMemFieldDef
              end
              else
                CurFieldDef := nil;

              if not (((not Assigned(NxtFieldDef)) = (fctDeleted in FFieldChangesets[i]))
                and ((not Assigned(CurFieldDef)) = (fctAdded in FFieldChangesets[i]))) then
                raise EMemDBInternalException.Create(S_TABLE_ADJUST_FAILED_1);

              if fctDeleted in  FFieldChangesets[i] then
              begin
                FieldData.Release;
                RowFields.Items[i] := TMemDeleteSentinel.Create;
              end
              else if fctAdded in FFieldChangesets[i] then
              begin
                FieldData := TMemFieldData.Create;
                FieldData.FDataRec.FieldType :=
                  (NC.FieldDefs.Items[i] as TMemFieldDef).FieldType;
                //Zero data OK, not explicitly representing NULL's.

                RowFields.AddNoRef(FieldData); //Ref count of 1 is what we want.
              end
            end;
            if not Row.CheckFormatAgainstMeta(FTid, abNext, NC, pinEvolve) then
              raise EMemDbInternalException.Create(S_TABLE_ADJUST_FAILED_2);
          end;
        end;
        FParentTable.FMasterRowList.GetAnotherItem(IRec);
      end;
    except
      //Might actually be in some nasty intermediate state, but
      //better that, (and it be rediscovered on next commit attempt),
      //than keep prohibit lock and hence not try to
      //adjust / finish adjusting structure when we should.
      FParentTable.FindRmRowProhibitLock(FTid, true);
      raise;
    end;
  finally
    FParentTable.FMasterRowLock.Release;
  end;
end;

constructor TTidLocal.Create;
begin
  inherited;
  DLItemInitObj(self, @FTidLocalLinks);
  Assert(not Assigned(MyCache));
  FLocalIndexCopies := TReffedList.Create;
  FCPRows := TIndexedStoreO.Create;

  FIndexHelper := TMemDblBufListHelper.Create;
  FFieldHelper := TMemDblBufListHelper.Create;
  FEmptyList := TMemStreamableList.Create;
  FIndexHelper.OnChangeRequest := HandleHelperChangeRequest;
  FFieldHelper.OnChangeRequest := HandleHelperChangeRequest;
end;

procedure TTidLocal.CreateCachedInternals(const Tid: TTransactionId);
begin
  FMyCache := GetCacheBlockForTid(Tid).TidLocalCache;
end;

procedure TTidLocal.CreateFromCache(Cache: TLSLCache);
begin
  Assert(MyCache = Cache);
  DLItemInitObj(self, @FTidLocalLinks);
  Assert(Cache = MyCache);
  FLocalIndexCopies := TReffedList.Create;
  inherited;
end;

procedure TTidLocal.Init(Parent: TMemDBTablePersistent; const Tid: TTransactionId);
var
  AddRef: boolean;
{$IFOPT C+}
  OtherTidLocal: TTidLocal;
{$ENDIF}
begin
  FParentTable := Parent;

  FTid := Tid;
  FParentTable.FTidLocalLock.Acquire;
  try
{$IFOPT C+}
    OtherTidLocal := FParentTable.FTidLocalStructures.FLink.Owner as TTidLocal;
    while Assigned(OtherTidLocal) do
    begin
      Assert(OtherTidLocal.FTid <> Tid);
      OtherTidLocal := OtherTidLocal.FTidLocalLinks.FLink.Owner as TTidLocal;
    end;
{$ENDIF}
    AddRef := DLList.DlItemIsEmpty(@FParentTable.FTidLocalStructures);
    DLList.DLListInsertTail(@FParentTable.FTidLocalStructures, @FTidLocalLinks);
  finally
    FParentTable.FTidLocalLock.Release;
  end;
  if AddRef then
    FParentTable.HandleAddRefForTidLocal(self);
end;


procedure TTidLocal.DestroyCommon;
var
  Release: boolean;
begin
  if Assigned(FParentTable) then
  begin
    FParentTable.FTidLocalLock.Acquire;
    try
      DLList.DLListRemoveObj(@FTidLocalLinks);
      Release := DLList.DlItemIsEmpty(@FParentTable.FTidLocalStructures);
    finally
      FParentTable.FTidLocalLock.Release;
    end;
    if Release then
      FParentTable.HandleReleaseForTidLocal(self);
  end;
  FParentTable := nil;

  //Cached metadata, not cached local objects.
  FCachedCur.Release;
  FCachedNxt.Release;
  FCachedCur := nil;
  FCachedNxt := nil;
  FCachedCurValid := false;
  FCachedNxtValid := false;

  FLocalIndexCopies.Release; //With contained indexes.
  FNewBuildIndices.Release;
  FInternalIndexCopy.Release;
  FTmpDeleting.Release;

  FLocalIndexCopies := nil;
  FNewBuildIndices := nil;
  FInternalIndexCopy := nil;
  FTmpDeleting := nil;
end;


procedure TTidLocal.Reset(Cache: TLSLCache);
var
  Tag: Pointer;
  IRec: TItemRec;
  IndNodeClassType: TIndexNodeClass;

begin
  Assert(Cache = MyCache);
  Assert(Assigned(FCPRows));

  Assert(FCPRows.IndexCount = 0);
  while FCPRows.IndexCount > 0 do
  begin
    FCPRows.IndexInfoByOrdinal(0, Tag, IndNodeClassType);
    FCPRows.DeleteIndex(Tag, false);
  end;
  IRec := FCPRows.GetAnItem;
  Assert(not Assigned(IRec));
  while Assigned(IRec) do
  begin
    FCPRows.RemoveItem(IRec);
    IRec := FCPRows.GetAnItem;
  end;

  DestroyCommon;

  FIndexHelper.ClearLists;
  FFieldHelper.ClearLists;
  Assert(FEmptyList.Count = 0);

  FDataChanged := false;
  FDataChangePrePrepare := false;
  FIndexingChangeRequired := false;
  FLayoutChangeRequired := false;
  FInternalIndexChangeset := [];
  SetLength(FIndexChangesets, 0);
  SetLength(FFieldChangesets, 0);
  FCacheReenter := false;
  inherited;
end;

destructor TTidLocal.Destroy;
begin
  Assert((not Assigned(FCPRows)) or (FCPRows.Count = 0));
  FCProws.Free;

  DestroyCommon;

  FIndexHelper.Free;
  FFieldHelper.Free;
  FEmptyList.Release;
  inherited;
end;

function TTidLocal.ChangedRowCount: Int64;
begin
  result := FCPRows.Count;
end;

procedure TTidLocal.ToJournal(Stream: TStream; const Compat: TMemDBCompatOptions);
var
  IRec: TItemRec;
  Row: TMemDBRow;
begin
  WrTag(Stream, mstIndexedListStart);
  IRec := FCPRows.GetAnItem;
  while Assigned(IRec) do
  begin
    Row := IRec.Item as TMemDBRow;
    if Row.AnyChangesForTid(self.FTid, nil) then //Some Items are pinned not changed.
    begin
      Row.ToJournal(self.FTid, Stream, Compat, nil);
    end;
    FCPRows.GetAnotherItem(IRec);
  end;
  WrTag(Stream, mstIndexedListEnd);
end;

procedure TTidLocal.ToScratchAsynchronous(Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  IRoot: TMemDBIndexGeneric;
  INode: TMemDbIndexLeafGeneric;
  Row: TMemDBRow;
  FieldDefs: TMemStreamableList;
  IdxDef: TMemIndexDef;

begin
  WrTag(Stream, mstIndexedListStart);
  //Transaction local master index.
  IRoot := GetUserIndexRoot(IdxDef, '');
  if not Assigned(IRoot) then
    raise EMemDBInternalException.Create(S_ASYNC_CHECK_NO_INDEX_ROOT);
  FieldDefs := META_CurFieldDefList;
  if not Assigned(FieldDefs) then
    raise EMemDBInternalException.Create(S_ASYNC_CHECK_NO_FIELD_DEFS);

  INode := IRoot.Locate(abCurrent, ptFirst, nil);
  while Assigned(INode) do
  begin
    Row := INode.Row as TMemDBRow;
    //Isolation level not a problem - no Nxt (not modified).
    //Pins the row's data from the INode. In the internal master index, so
    //we expect data for this txion (not iterating the more racy master row
    //list): false means no data.
    if not Row.PinForCursorFromInode(FTid, INode, pinEvolve) then
      raise EMemDBInternalException.Create(S_ASYNC_CHECK_PIN_FROM_INODE_FAILED);

    if not Row.CheckFormatAgainstMetaDefs(FTid, abCurrent, FieldDefs, pinEvolve) then
      raise EMemDbInternalException.Create(S_ASYNC_CHECK_BAD_FORMAT);

    //Streams the data pinned above (GetCurForToScratch re-uses the pin).
    Row.ToScratch(FTid, Stream, Compat, Ctxt);

    INode := IRoot.Locate(abCurrent, ptNext, INode);
  end;
  WrTag(Stream, mstIndexedListEnd);
end;

procedure TTidLocal.ToScratchSynchronous(Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  IRec: TItemRec;
  Row: TMemDBRow;
  Cur: TMemDBStreamable;
begin
  WrTag(Stream, mstIndexedListStart);
  FParentTable.FMasterRowLock.Acquire;
  try
    IRec := FParentTable.FMasterRowList.GetAnItem;
    while Assigned(IRec) do
    begin
      Row := IRec.Item as TMemDBRow;
      Cur := Row.GetCurUnderCommitLock;
      if Assigned(Cur) then
        Row.ToScratch(self.FTid, Stream, Compat, Ctxt);
      FParentTable.FMasterRowList.GetAnotherItem(IRec);
    end;
  finally
    FParentTable.FMasterRowLock.Release;
  end;
  WrTag(Stream, mstIndexedListEnd);
end;

function TTidLocal.LookaheadHelper(Stream: TStream; Scratch: boolean; var Created: boolean): TMemDBRow;
var
  Pos: Int64;
  Tag: TMemStreamTag;
  RowId: TGUID;
  SV: TRowSearchVal;
  RV: TISRetVal;
  IRec: TItemRec;
  RCur: TMemDBStreamable;
begin
  Created := false;
  Pos := Stream.Position;
  Tag := RdTag(Stream);
  case Tag of
    mstRowStartV2:
    begin
      RowId := RdGuid(Stream);
      if Scratch then
      begin
        result := TMemDBRow.Create;
        Created := true;
        result.Init(FParentTable, RowId);
      end //DCPHandler will insert into master list, and de-dupe guids.
      else
      begin
        SV := TRowSearchVal.Create;
        try
          SV.FGuid := RowId;
          FParentTable.FMasterRowLock.Acquire;
          try
            RV := FParentTable.FMasterRowList.FindByIndex(Pointer(1), SV, IRec);
            if RV = rvOK then
            begin
              result := IRec.Item as TMemDBRow;
              //From journal replay cases, we do not expect concurrent
              //modification of state
              RCur := result.GetCurUnderCommitLock;
              if not Assigned(RCur) then
                raise EMemDBInternalException.Create(S_CONCURRENT_MODIFY_DURING_REPLAY);
            end
            else
              if RV <> rvNotFound then
                raise EMemDBInternalException.Create(S_INTERNAL_LIST_ERROR_REPLAY);
          finally
            FParentTable.FMasterRowLock.Release;
          end;
        finally
          SV.Free;
        end;
        if RV = rvOK then
          result := IRec.Item as TMemDBRow
        else
        begin
          Assert(not Assigned(IRec));
          result := TMemDBRow.Create;
          Created := true;
          result.Init(FParentTable, RowId);
        end;
      end;
    end;
    mstIndexedListEnd: result := nil;
  else
    raise EMemDBException.Create(S_INDEXED_LIST_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
  end;
  Stream.Seek(Pos, TSeekOrigin.soBeginning);
end;

procedure TTidLocal.FromJournal(Stream: TStream; const ReplayDets: TMemDBJournalReplayDetails);
var
  Row: TMemDBRow;
  Created: boolean;
begin
  ExpectTag(Stream, mstIndexedListStart);
  Row := LookaheadHelper(Stream, false, Created);
  while Assigned(Row) do
  begin
    Row.FromJournal(FTid, Stream, nil, ReplayDets);
    if Created then
      Row.FProxy.Release;
    Row := LookaheadHelper(Stream, false, Created);
  end;
  ExpectTag(Stream, mstIndexedListEnd);
end;

procedure TTidLocal.FromScratch(Stream: TStream; Opts:TOptimizeSet; const ReplayDets: TMemDBJournalReplayDetails);
var
  Row: TMemDBRow;
  Created: boolean;
begin
  ExpectTag(Stream, mstIndexedListStart);
  Row := LookaheadHelper(Stream, true, Created);
  while Assigned(Row) do
  begin
    //Row DCP handler, Row CPTid handler handle reffing, and
    //all insertion except master list.
    Row.FromScratch(FTid, Stream, Opts, nil, ReplayDets);
    if Created then
      Row.FProxy.Release;
    Row := LookaheadHelper(Stream, true, Created);
  end;
  ExpectTag(Stream, mstIndexedListEnd);
end;

procedure TTidLocal.RowCPTidHandle(Sender: TObject; const Update: TTidUpdate);
var
  IRec: TItemRec;
  GeneralPre, GeneralPost:boolean;
  RV: TISRetVal;
begin
  Assert(Assigned(Sender));
  GeneralPre := Update.Changes.Pre or Update.Pins.Pre;
  GeneralPost := Update.Changes.Post or Update.Pins.Post;
  if GeneralPost <> GeneralPre then
  begin
    Assert(Update.Tid = FTid);
    if GeneralPost then
    begin
      RV := FCPRows.AddItem(Sender, IRec);
      if RV <> rvOK then
        raise EMemDBInternalException.Create(S_INTERNAL_LIST_ERROR_ROW_HANDLING);
    end
    else
    begin
      //Take advantage of a neat trick whereby we commit/rollback rows in order,
      //and then we don't need an index, we know we're always doing it to
      //the first row.
      IRec := FCPRows.GetAnItem;
      if not (Assigned(IRec) and (IRec.Item = Sender)) then
        raise EMemDBInternalException.Create(S_ROW_MAINT_INTERNAL);
      RV := FCPRows.RemoveItem(IRec);
      if RV <> rvOK then
        raise EMemDBInternalException.Create(S_INTERNAL_LIST_ERROR_ROW_HANDLING);
    end;
  end;
  //And now deal with NoChanges -> Changes transition separately.
  if Update.Changes.Post then
    FDataChanged := FDataChanged or (Sender as TMemDBRow).AnyChangesForTid(Update.Tid, nil);
end;

procedure TTidLocal.CheckTableRowCount;
var
  LM: TMemDBStreamable;
  LatestMeta: TMemTableMetadataItem;
  FieldsNull: boolean;
  BufSel: TABSelType;
  RV: TISRetVal;
  IRec: TItemRec;
  Row: TMemDBRow;
  RowCur, RowNext: TMemDBStreamable;
  Added, Changed, Deleted, Null:boolean;
begin
  LM := FParentTable.Metadata.GetPinLatest(Tid, BufSel, pinFinalCheck);
  FieldsNull := NotAssignedOrSentinel(LM);
  if not FieldsNull then
  begin
    LatestMeta := LM as TMemTableMetadataItem;
    FieldsNull := LatestMeta.FieldDefs.Count = 0;
  end;
  if not FieldsNull then
    exit;
  //Need to check all rows in table are modded for our Tid, and have
  //delete sentinel. Sorry, need master row lock at this point.

  //Addition in other transactions prevented by addition lock.
  FParentTable.FMasterRowLock.Acquire;
  try
    IRec := FParentTable.FMasterRowList.GetAnItem;
    while Assigned(IRec) do
    begin
      Row := IRec.Item as TMemDBRow;
      RowCur := Row.GetCurUnderCommitLock;
      RowNext := Row.GetNext(FTid);
      Row.ChangeFlagsFromPinned(RowCur, RowNext,
        Added, Changed, Deleted, Null);
      //Hmm. Can some of the rows be Null, not deleted?
      //Yes, because previous trans can have made rows null
      if not (Deleted or Null) then
        raise EMemDBConsistencyException.Create(S_TABLE_WITH_NO_FIELDS_HAS_ROWS);
      RV := FParentTable.FMasterRowList.GetAnotherItem(IRec);
      Assert(RV in [rvOK, rvNotFound]);
    end;
  finally
    FParentTable.FMasterRowLock.Release;
  end;
end;

procedure TTidLocal.CheckChangedRowStructure;
var
  IRec: TITemRec;
  Row: TMemDBRow;
  MRMeta: TMemTableMetadataItem;
  Streamable: TMemDbStreamable;
  bufSel: TABSelType;

begin
  //Noticeably since this involves all local (or pinned) structures,
  //this does not need to be protected by commit lock.
  Streamable := FParentTable.FMetadata.GetPinLatest(FTid, bufSel, pinFinalCheck);
  if not Assigned(Streamable) then
    raise EMemDBInternalException.Create(S_INTERNAL_CHECKING_STRUCTURE);
  if (Streamable is TMemDeleteSentinel) then
    exit; //Can get here in deleted case.

  MRMeta := Streamable as TMemTableMetadataItem;
  Assert(Assigned(MrMeta.FieldDefs));
  Assert(MrMeta.FieldDefs is TMemStreamableList);

  IRec := FCPRows.GetAnItem;
  while Assigned(IRec) do
  begin
    Row := IRec.Item as TMemDBRow;
    if Row.AnyChangesForTid(self.FTid, nil) then
    begin
      Streamable := Row.GetPinLatest(FTid, bufSel, pinFinalCheck);
      //Can have null rows? Not if you managed to pin it. If CPTid,
      //then you managed to pin or create next, and that shouldn't be undone until
      //commit / rollback, so should be assigned.
      Assert(Assigned(Streamable));
      if (Streamable is TMemDeleteSentinel) then
      begin
        //Next row.
        FCPRows.GetAnotherItem(IRec);
        continue;
      end;

      //Checks here same as before, except we don't check MetaFieldDef.FieldIndex,
      //but that should have been checked earlier in ReGenChangesets.
      //We also check similar arrangement of delete sentinels.
      if not Row.CheckFormatAgainstMeta(FTid, TABSelType.abLatest, MRMeta, pinFinalCheck) then
          raise EMemDBInternalException.Create(S_FIELDS_NOT_SAME_AS_META)
          //Should never happen whilst we're generating these changes ourselves.
    end;
    FCPRows.GetAnotherItem(IRec);
  end;
end;

type
  TBuildValidateIdxParallelContext = record
    LocalIter: boolean;
    Opts: TOptimizeSet;
    Compat: TMemDBCompatOptions;
  end;
  PBuildValidateIdxParallelContext = ^TBuildValidateIdxParallelContext;

function TTidLocal.ThrottleBuildValidateNewIndexParallel(Ref1, Ref2: pointer): pointer;
begin
  FParentTable.FParentDB.FIndexThrottle.Acquire;
  try
    result := BuildValidateNewIndexParallel(Ref1, Ref2);
  finally
    FParentTable.FParentDB.FIndexThrottle.Release;
  end;
end;

function TTidLocal.BuildValidateNewIndexParallel(Ref1, Ref2: pointer): pointer;
var
  NC: TMemTableMetadataItem;
  IDef: TMemIndexDef;
  i: integer;
  FieldDefs: TMemFieldDefs;
  CompactOffsets, SparseOffsets, CheckOffsets: TFieldOffsets;
  NextBufSelector: TBufSelector;
  Context: PBuildValidateIdxParallelContext;
  NewIndex: TMemDBIndex;
  Row: TMemDBRow;
  IRec: TItemRec;
  j: integer;
  INode, ValINode: TMemDBIndexLeafGeneric;
  PinRet, TreeRet: boolean;
  PinFields: TMemDBStreamable;
  CurFields, PrevFields: TMemRowFields;
  DCPHeldRow: TMemDBRow;

begin
  INode := nil;
  NewIndex := nil;
  PrevFields := nil;
  result := nil;
  DCPHeldRow := nil;
  try
    Context := PBuildValidateIdxParallelContext(Ref1);
    i := Integer(Ref2);
    NextBufSelector := MakeNextBufSelector(FTid);

    //Only get next metadata copy here, because del table -> No NC.
    NC := FParentTable.Metadata.GetNext(Tid) as TMemTableMetadataItem;
    Assert(Assigned(NC));

    IDef := NC.IndexDefs[i] as TMemIndexDef;
    FieldDefs := FParentTable.FieldsByNames(NextBufSelector,
                                            IDef.FieldArray,
                                            SparseOffsets, pinEvolve);
    Assert(Length(FieldDefs) = Length(SparseOffsets));
    if not (IDef.FieldNameCount = Length(FieldDefs)) then
      raise EMemDbInternalException.Create(S_ERROR_GETTING_OFFSETS_IN_INDEX_BUILD);

    SetLength(CompactOffsets, Length(SparseOffsets));
    for j := 0 to Pred(Length(CompactOffsets)) do
      CompactOffsets[j] := FieldDefs[j].FieldIndex;

    NewIndex := TMemDBIndex.Create;
    NewIndex.CreateCachedInternals(FTid, false);

    with NewIndex as TMemDBIndex do
    begin
      FinalFieldOffsets := CompactOffsets;
      SparseFieldOffsets := SparseOffsets;
    end;

    try
      if Context.LocalIter then
        IRec := FCPRows.GetAnItem
        //LocalIter, row prohibit locks prevent new rows being *comitted*.
      else
      begin
        if OptApplies(optGuaranteedSerial, Context.Opts) then
          IRec := FParentTable.FMasterRowList.GetAnItem
        else
        begin
          FParentTable.FMasterRowLock.Acquire;
          try
            //But only master row lock protects against concurrent insertion into
            //the structure (separate user operations)
            IRec := FParentTable.FMasterRowList.GetAnItem;
            if Assigned(IRec) then
              Row := IRec.Item as TMemDBRow
            else
              Row := nil;
            while Assigned(IRec) and not Row.DCPHold do
            begin
              FParentTable.FMasterRowList.GetAnotherItem(IRec);
              if Assigned(IRec) then
                Row := IRec.Item as TMemDBRow
              else
                Row := nil;
            end;
            DCPHeldRow := Row;
          finally
            FParentTable.FMasterRowLock.Release;
          end;
        end;
      end;

      while Assigned(IRec) do
      begin
        Row := IRec.Item as TMemDBRow;

        //Don't gratuitously create INodes if we don't need them.
        if not Assigned(INode) then
          INode := TMemDBIndexLeaf.Create;

        //First, pin.
        if Context.LocalIter then
        begin
          //Expect all rows modded and atomic view, try next bufsel.
          //Table deletion should not get here.
          PinRet := Row.PinForIndex(FTid, abNext, INode);
          if not PinRet then
            raise EMemDBInternalException.Create(S_PIN_FAILED_DURING_INDEX_BUILD);
        end
        else
        begin
          //Not necessarily all rows modded,
          //May have some deleted or NULL rows.
          //Also, Cur data may have changed behind our back,

          //However, ABLatest pin should not be able to resurrect data
          //(would fail concurrency check).
          PinRet := Row.PinForIndex(FTid, abLatest, INode);
        end;

        //Then add to tree
        if PinRet then
        begin
          TreeRet := NewIndex.Add(abCurrent, INode);
          if not TreeRet then
            raise EMemDBInternalException.Create(S_INSERT_FAILED_DURING_INDEX_BUILD);
        end;
        //All done, next row.
        if Context.LocalIter then
          FCPRows.GetAnotherItem(IRec)
        else
        begin
          if OptApplies(optGuaranteedSerial, Context.Opts) then
            FParentTable.FMasterRowList.GetAnotherItem(IRec)
          else
          begin
            FParentTable.FMasterRowLock.Acquire;
            try
              Assert(IRec.Item = Row);
              Assert(Row = DCPHeldRow);
              FParentTable.FMasterRowList.GetAnotherItem(IRec);
              if Assigned(IRec) then
                Row := IRec.Item as TMemDBRow
              else
                Row := nil;
              while Assigned(IRec) and not Row.DCPHold do
              begin
                FParentTable.FMasterRowList.GetAnotherItem(IRec);
                if Assigned(IRec) then
                  Row := IRec.Item as TMemDBRow
                else
                  Row := nil;
              end;
              DCPHeldRow.DCPRelease;
              DCPHeldRow := Row;
            finally
              FParentTable.FMasterRowLock.Release;
            end;
          end;
        end;
      end;
      //Added all the rows.
    finally
      DCPHeldRow.DCPRelease;
    end;

    //Now validate the entire index if applicable.
    if IDef.IndexAttrs * [iaUnique, iaNotZero, iaNotNull] <> [] then
    begin
      ValINode := NewIndex.Locate(abCurrent, ptFirst, nil);
      while Assigned(ValINode) do
      begin
        //Don't bother pinning code here, get straight from the INode.
        //We are validating what the index really is,
        //not any local pinned view of things.
        Assert(Assigned(ValINode.Pin));
  {$IFOPT C+}
        Assert(TObject(ValINode.Pin) is PMemDBIndexPin);
  {$ENDIF}
        PinFields := PMemDBIndexPin(ValINode.Pin).PinnedItem;

        if NotAssignedOrSentinel(PinFields) then
          raise EMemDBInternalException.Create(S_PIN_FIELDS_FAILURE_DURING_INDEX_VALIDATE);

        CurFields := PinFields as TMemRowFields;
        if CurFields.Sparse then
          CheckOffsets := SparseOffsets
        else
          CheckOffsets := CompactOffsets;
        //CurFields assigned.

        //OK, how do we get the subset of fields required for the index?
        if iaNotZero in IDef.IndexAttrs then
        begin
          if AllFieldsZero(CurFields, CheckOffsets) then
            raise EMemDBConsistencyException.Create(S_INDEX_CONSTRAINT_ZERO);
        end;
        if iaNotNull in IDef.IndexAttrs then
        begin
          if AnyFieldsNull(CurFields, CheckOffsets) then
            raise EMemDBConsistencyException.Create(S_INDEX_CONSTRAINT_NOT_NULL);
        end;
        if (iaUnique in IDef.IndexAttrs) and Assigned(PrevFields) then
        begin
          //Do we expect sparseness to always be the same for the different rows?
          //Sparse if table format change, else compact, and we're supposed to
          //do all the rows in such cases.
          if CurFields.Sparse <> PrevFields.Sparse then
            raise EMemDbInternalException.Create(S_SPARSENESS_DIFFERS_CHECKING_INDEX);
          //We could handle such cases, but do not expect them.
          if SameLayoutFieldsSame(CurFields, PrevFields, CheckOffsets) then
          begin
            if not AnyFieldsNull(CurFields, CheckOffsets) then
              raise EMemDBConsistencyException.Create(S_INDEX_CONSTRAINT_UNIQUE);
          end;
        end;

        PrevFields := CurFields;
        ValINode := NewIndex.Locate(abCurrent, ptNext, ValINode);
      end
    end;
    result := NewIndex;
    NewIndex := nil;
    Assert(not Assigned(INode));
  finally
    INode.Release;
    NewIndex.Release;
  end;
end;

function TTidLocal.ThrottleBuildValidateInternalIndexParallel(Ref1, Ref2: pointer): pointer;
begin
  FParentTable.FParentDB.FIndexThrottle.Acquire;
  try
    result := BuildValidateInternalIndexParallel(Ref1, Ref2);
  finally
    FParentTable.FParentDB.FIndexThrottle.Release;
  end;
end;

function TTidLocal.BuildValidateInternalIndexParallel(Ref1, Ref2: pointer): pointer;
var
  NewIndex: TMemDBIndexInternal;
  INode: TMemDBIndexLeafGeneric;
  Context: PBuildValidateIdxParallelContext;
  Row: TMemDBRow;
  IRec: TItemRec;
  PinRet, TreeRet: boolean;
  DCPHeldRow: TMemDBRow;

begin
  INode := nil;
  NewIndex := nil;
  result := nil;
  DCPHeldRow := nil;
  try
    Context := PBuildValidateIdxParallelContext(Ref1);
    NewIndex := TMemDBIndexInternal.Create;
    NewIndex.CreateCachedInternals(FTid, true);

    try
      if Context.LocalIter then
        IRec := FCPRows.GetAnItem
        //LocalIter, row prohibit locks prevent new rows being *comitted*.
      else
      begin
        if OptApplies(optGuaranteedSerial, Context.Opts) then
          IRec := FParentTable.FMasterRowList.GetAnItem
        else
        begin
          FParentTable.FMasterRowLock.Acquire;
          try
            //But only master row lock protects against concurrent insertion into
            //the structure (separate user operations)
            IRec := FParentTable.FMasterRowList.GetAnItem;
            if Assigned(IRec) then
              Row := IRec.Item as TMemDBRow
            else
              Row := nil;
            while Assigned(IRec) and not Row.DCPHold do
            begin
              FParentTable.FMasterRowList.GetAnotherItem(IRec);
              if Assigned(IRec) then
                Row := IRec.Item as TMemDBRow
              else
                Row := nil;
            end;
            DCPHeldRow := Row;
          finally
            FParentTable.FMasterRowLock.Release;
          end;
        end;
      end;

      while Assigned(IRec) do
      begin
        Row := IRec.Item as TMemDBRow;

        if not Assigned(INode) then
          INode := TMemDBInternalIndexLeaf.Create;

        if Context.LocalIter then
        begin
          PinRet := Row.PinForIndex(FTid, abNext, INode);
          if not PinRet then
            raise EMemDBInternalException.Create(S_PIN_FAILED_DURING_INTERNAL_INDEX_BUILD);
        end
        else
          PinRet := Row.PinForIndex(FTid, abLatest, INode);

        if PinRet then
        begin
          TreeRet := NewIndex.Add(abCurrent, INode);
          if not TreeRet then
            raise EMemDBInternalException.Create(S_INSERT_FAILED_DURING_INTERNAL_INDEX_BUILD);
        end;
        //All done, next row.
        if Context.LocalIter then
          FCPRows.GetAnotherItem(IRec)
        else
        begin
          if OptApplies(optGuaranteedSerial, Context.Opts) then
            FParentTable.FMasterRowList.GetAnotherItem(IRec)
          else
          begin
            FParentTable.FMasterRowLock.Acquire;
            try
              Assert(IRec.Item = Row);
              Assert(Row = DCPHeldRow);
              FParentTable.FMasterRowList.GetAnotherItem(IRec);
              if Assigned(IRec) then
                Row := IRec.Item as TMemDBRow
              else
                Row := nil;
              while Assigned(IRec) and not Row.DCPHold do
              begin
                FParentTable.FMasterRowList.GetAnotherItem(IRec);
                if Assigned(IRec) then
                  Row := IRec.Item as TMemDBRow
                else
                  Row := nil;
              end;
              DCPHeldRow.DCPRelease;
              DCPHeldRow := Row;
            finally
              FParentTable.FMasterRowLock.Release;
            end;
          end;
        end;
      end;
    finally
      DCPHeldRow.DCPRelease;
    end;
    //Added all the rows, no extra validation required.
    result := NewIndex;
    NewIndex := nil;
    Assert(not Assigned(INode));
  finally
    NewIndex.Release;
    INode.Release;
  end;
end;

procedure TTidLocal.BuildValidateNewIndexesCommon(LocalIter: boolean; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions);
var
  NewBuild: TReffedList;
  i: integer;
{$IFOPT C+}
  ProhibitLock: PRowChangeLock;
{$ENDIF}

  UIdxContext: TBuildValidateIdxParallelContext;
  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  RIdx: integer;

begin
  if Assigned(FNewBuildIndices) then
    exit; //Inside lock case, may have previously been built outside lock.

  NewBuild := nil;
  UIdxContext.LocalIter := LocalIter;
  UIdxContext.Opts := Opts;
  UIdxContext.Compat := Compat;

  //Re-asses opts, depending on how many indexes we actually need to build
  //in parallel.
  PCount := 0;
  for i := 0 to Pred(Length(FIndexChangesets)) do
  begin
    if FIndexChangesets[i] * [ictAdded, ictChangedFieldNumber] <> [] then
      Inc(PCount);
  end;
  if FInternalIndexChangeset * [ictAdded] <> [] then
    Inc(PCount);

  if PCount <= 1 then
    Exclude(Opts, optIndexBuildParallel);
  PCount := 0;
  //Opt re-assesment done.

  if OptApplies(optIndexBuildParallel, Opts) then
    ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);

  try
{$IFOPT C+}
    if LocalIter then
    begin
      //Check that we hold a concurrent row modification lock.
      ProhibitLock := FParentTable.FindRowProhibitLock(FTid, true);
      Assert(Assigned(ProhibitLock));
      Assert(ProhibitLock.ProhibitAdd);
      Assert(ProhibitLock.ProhibitChange);
      Assert(ProhibitLock.ProhibitDelete);
    end;
{$ENDIF}

    NewBuild := TReffedList.Create;
    NewBuild.Count := Length(FIndexChangesets);

    for i := 0 to Pred(Length(FIndexChangesets)) do
    begin
      if FIndexChangesets[i] * [ictAdded, ictChangedFieldNumber] <> [] then
      begin
        if OptApplies(optIndexBuildParallel, Opts) then
          ParallelAddHandler(ThrottleBuildValidateNewIndexParallel, @UIdxContext, Pointer(i),
            Handlers, Refs1, Refs2, Excepts, Rets, PCount)
        else
          NewBuild.Items[i] := TMemDbIndex(BuildValidateNewIndexParallel(
            @UIdxContext, Pointer(i)));
      end; //If modded index.
    end; //For index changeset.

    //Now master index. Same idea, different types, no validation.
    if FInternalIndexChangeset * [ictAdded] <> [] then
    begin
      Assert(not Assigned(FInternalIndexCopy)); //Not retrieved from initial index clone.
      if OptApplies(optIndexBuildParallel, Opts) then
        ParallelAddHandler(ThrottleBuildValidateInternalIndexParallel, @UIdxContext, nil,
          Handlers, Refs1, Refs2, Excepts, Rets, PCount)
      else
        FInternalIndexCopy := TMemDBIndexInternal(
          BuildValidateInternalIndexParallel(@UIdxContext, nil));
    end;

    if OptApplies(optIndexBuildParallel, Opts) and (PCount > 0) then
    begin
      try
        ExecParallel(Handlers, Refs1, Refs2, Excepts, Rets, @MemDBXlateExceptions);
      except
        for i := Low(Rets) to High(Rets) do
          TReffed(Rets[i]).Release;
        raise;
      end;

      RIdx := 0;
      for i := 0 to Pred(Length(FIndexChangesets)) do
      begin
        if FIndexChangesets[i] * [ictAdded, ictChangedFieldNumber] <> [] then
        begin
          NewBuild[i] := TReffed(Rets[RIdx]) as TMemDBIndex;
          Inc(RIdx);
        end;
      end;
      if FInternalIndexChangeset * [ictAdded] <> [] then
      begin
        FInternalIndexCopy := TReffed(Rets[RIdx]) as TMemDBIndexInternal;
        Inc(RIdx);
      end;
      Assert(RIdx = PCount);
    end;

    FNewBuildIndices := NewBuild;
    NewBuild := nil;
  finally
    NewBuild.Release;
  end
end;

procedure TTidLocal.BuildValidateNewIndexesOutsideCommitLock(Opts:TOptimizeSet; const Compat: TMemDBCompatOptions);
begin
  BuildValidateNewIndexesCommon(true, Opts, Compat);
end;

procedure TTidLocal.BuildValidateNewIndexesInsideCommitLock(Opts:TOptimizeSet; const Compat: TMemDBCompatOptions);
begin
  BuildValidateNewIndexesCommon(false, Opts, Compat);
end;

function TTidLocal.GetIPinForIndex(Row: TMemDBRow; Index: TMemDbIndexGeneric; IndexSel: TAbSelType; var IPinListTmp: TList): PMemDbIndexPin;
var
  j, k, fnd: integer;
  Alias, FndAlias: TMemDbIndexLeafGeneric;
begin
  //Humm. We need to PinCurrent from the INode's point of view.
  //Bit clunky, but safer.
  result := nil;
  FndAlias := nil;
  Row.MakeCandidateIPins(Index, IPinListTmp); //Probably only one, actually.
  try
    fnd := 0;
    for j := 0 to Pred(IPinListTmp.Count) do
    begin
      if Index.CheckNonAliasedPresent(IndexSel, PMemDbIndexPin(IPinListTmp[j]).INode, Alias) then
      begin
        result := PMemDbIndexPin(IPinListTmp[j]);
        Inc(fnd);
{$IFOPT C-}
        break;
{$ENDIF}
      end
      else
      begin
        //Couldn't find node in tree, but have found an alias,
        //which is the one we want, and quicker than tree searches.
        if Assigned(Alias) and (not Assigned(FndAlias)) then
        begin
          for k := Succ(j) to Pred(IPinListTmp.Count) do
          begin
            if PMemDbIndexPin(IPinListTmp[k]).INode = Alias then
            begin
              FndAlias := Alias;
              break;
            end;
          end;
{$IFOPT C-}
          if Assigned(FndAlias) then
          begin
            result := PMemDbIndexPin(IPinListTmp[k]);
            Inc(fnd);
            break;
          end;
{$ENDIF}
        end;
      end;
    end;
    if fnd > 1 then
    begin
      result := nil;
      raise EMemDBInternalException.Create(S_ERROR_IPINS_MODIFYING_INDEX);
    end
    else if (fnd > 0) and Assigned(FndAlias) then
    begin
      //Check that the alias we found was indeed the index node we were looking for.
      if result.INode <> FndAlias then
        raise EMemDBInternalException.Create(S_ERROR_IPINS_MODIFYING_INDEX_ALIAS);
    end;
  finally
    for j := 0 to Pred(IPinListTmp.Count) do
      if IPinListTmp[j] <> result then
        Row.ReleaseIndexPinOutsideLock(IPinListTmp[j], nil); //Cannot cache hint if its not ours.
  end;
end;

function TTidLocal.ThrottleBuildCheckPartialIndexParallel(Ref1, Ref2: pointer): pointer;
begin
  FParentTable.FParentDB.FIndexThrottle.Acquire;
  try
    result := BuildCheckPartialIndexParallel(Ref1,Ref2);
  finally
    FParentTable.FParentDB.FIndexThrottle.Release;
  end;
end;

function TTidLocal.CalcLargeCacheSize: integer;
var
  MasterRowCount: double;
  ChangeCount: double;
  CacheSize: double;
begin
  FParentTable.FMasterRowLock.Acquire;
  try
    MasterRowCount := FParentTable.FMasterRowList.Count;
  finally
    FParentTable.FMasterRowLock.Release;
  end;
  ChangeCount := 2* FCPRows.Count; //Edit is worst case.
  { Claude says, with more mathematical knowledge than me:
    U ≈ K × (log₂(M/K) + 1), capped at M.
    K = Number of changes, call it 2 for each FCPRow.
    M = Number of nodes in the old tree.
  }
  if (ChangeCount <= MasterRowCount) and (ChangeCount > 0) then
  begin
    CacheSize := ChangeCount
      * (Math.Log2(MasterRowCount / ChangeCount) + 1);
    if CacheSize > MasterRowCount then
      CacheSize := MasterRowCount;
  end
  else
    if ChangeCount > 0 then
      CacheSize := MasterRowCount
    else
      CacheSize := 0;

  Assert(CacheSize >= 0);

  CacheSize := CacheSize + SMALL_NODE_PIN_CACHE_SIZE;
  result := Trunc(CacheSize);
end;

function TTidLocal.BuildCheckPartialIndexParallel(Ref1, Ref2: pointer): pointer;
var
  C: TMemDBStreamable;
  CC: TMemTableMetadataItem;
  Index: TMemDBIndex;
  IRec: TItemRec;
  Row: TMemDBRow;
  Cur, Nxt, Other: TMemDBStreamable;
  CurFields, OtherFields: TMemRowFields;
  IPin: PMemDbIndexPin;
  NewINode, OtherNode: TMemDBIndexLeafGeneric;
  CCDef: TMemIndexDef;
  FieldDefs: TMemFieldDefs;
  SparseOffsets, CompactOffsets: TFieldOffsets;
  CurrentBufSelector: TBufSelector;
  UserIndex: TMemDBIndex;
  i, k: integer;
  Added,Changed,Deleted,Null: boolean;
  Ret: boolean;
  Pos: TMemAPIPosition;
  ListTmp: TList;

begin
  i := Integer(Ref1);
  //If partial index not added, deleted, changed then
  //CC definition is still current.
  C := FParentTable.Metadata.PinCurrent(FTid, pinFinalCheck);
  Assert(Assigned(C));
  Assert(C is TMemTableMetadataItem);
  CC := C as TMemTableMetadataItem;
  CurrentBufSelector := MakeCurrentBufSelector(FTid);

  //First, index modification:
  Index := FParentTable.FMasterIndexes[i] as TMemDbIndex;
  Index.RootToNext; //All manipulation here in abNext copy of index.

  ListTmp := nil;
  try
    Index.PushLargeCache(CalcLargeCacheSize);

    //TidLocal row set will not change under commit lock.
    IRec := FCPRows.GetAnItem;
    while Assigned(IRec) do
    begin
      Row := IRec.Item as TMemDBRow;

      if Row.AnyChangesForTid(self.FTid, nil) then
      begin //Save ourselves unnecessary index traversal.

        Cur := Row.GetCurUnderCommitLock;
        Nxt := Row.GetNext(FTid);
        Row.ChangeFlagsFromPinned(Cur, Nxt, Added, Changed, Deleted, Null);

        if Changed or Deleted then
        begin
          IPin := GetIPinForIndex(Row, Index, abNext, ListTmp);
          try
            if not Assigned(IPin) then
                raise EMemDBInternalException.Create(S_ERROR_FINDING_PIN_FOR_INDEX_REMOVE);
            if IPin.PinnedItem <> Cur then
              raise EMemDBInternalException.Create(S_INTERNAL_ERROR_EVOLVING_1);
            Ret := Index.Remove(abNext, IPin.INode);
            if not Ret then
              raise EMemDBInternalException.Create(S_ERROR_MODIFYING_INDEX_REMOVE);
          finally
            Row.ReleaseIndexPinOutsideLock(IPin, Index.NodeCache);
          end;
        end
        else if Added or Null then
        begin
  {$IFOPT C+}
          IPin := GetIPinForIndex(Row, Index, abNext, ListTmp);
          try
            if Assigned(IPin) then
              raise EMemDBInternalException.Create(S_ERROR_UNEXPECTED_PIN_FOR_INDEX_REMOVE);
          finally
            Row.ReleaseIndexPinOutsideLock(IPin, Index.NodeCache);
          end;
  {$ENDIF}
        end;

        if Added or Changed then
        begin
          NewINode := TMemDbIndexLeaf.Create;
          try
            if not Row.PinForIndex(FTid, abNext, NewINode) then
              raise EMemDBInternalexception.Create(S_ERROR_PINNING_INDEX_ADD);

            if not Index.Add(abNext, NewINode) then
              raise EMemDBInternalexception.Create(S_ERROR_MODIFYING_INDEX_ADD);
          finally
            NewINode.Release; //Will unpin if necessary.
          end;
        end;
      end;
      FCPRows.GetAnotherItem(IRec);
    end; //Assigned IRec.
  finally
    ListTmp.Free;
  end;

  //OK, index modified. Now for some validation.

  CCDef := CC.IndexDefs[i] as TMemIndexDef;
  if CCDef.IndexAttrs * [iaUnique, iaNotZero, iaNotNull] <> [] then
  begin
    FieldDefs := FParentTable.FieldsByNames(CurrentBufSelector, CCDef.FieldArray, SparseOffsets, pinFinalCheck);

    Assert(Length(FieldDefs) = Length(SparseOffsets));
    if not (CCDef.FieldNameCount = Length(FieldDefs)) then
      raise EMemDbInternalException.Create(S_ERROR_GETTING_OFFSETS_IN_INDEX_VALIDATE);

    SetLength(CompactOffsets, Length(SparseOffsets));
    for k := 0 to Pred(Length(CompactOffsets)) do
      CompactOffsets[k] := FieldDefs[k].FieldIndex;

    UserIndex := Index as TMemDBIndex;

    //OK, now we can have the rows being marked as sparse, but since we're
    //not the index being rebuilt, this should not affect our offsets.
    if not (FieldOffsetsSame(UserIndex.FinalFieldOffsets, CompactOffsets) and
      FieldOffsetsSame(UserIndex.SparseFieldOffsets, SparseOffsets) and
      FieldOffsetsSame(UserIndex.SparseFieldOffsets, UserIndex.FinalFieldOffsets)) then
      raise EMemDBInternalException.Create(S_OFFSETS_UNEXPECTED_VALIDATING);

    ListTmp := nil;
    try
      IRec := FCPRows.GetAnItem;
      while Assigned(IRec) do
      begin
        Row := IRec.Item as TMemDBRow;
        //First off, is this row still in the index?
        IPin := GetIPinForIndex(Row, Index, abNext, ListTmp);
        try
          if Assigned(IPin) then
          begin
            //Again, no pinning with row here, just validating what's
            //well and truly in the index.

            //This says "cur" here, but it's just what's in the index,
            //current or next. Probably next, but read the index to be safe.

            Cur := IPin.PinnedItem;
            Assert(Assigned(Cur));
            Assert(Cur is TMemRowFields);
            CurFields := Cur as TMemRowFields;
            //We've checked compact, sparse offsets all the same.

            if iaNotZero in CCDef.IndexAttrs then
            begin
              if AllFieldsZero(CurFields, CompactOffsets) then
                raise EMemDBConsistencyException.Create(S_INDEX_CONSTRAINT_ZERO);
            end;
            if iaNotNull in CCDef.IndexAttrs then
            begin
              if AnyFieldsNull(CurFields, CompactOffsets) then
                raise EMemDBConsistencyException.Create(S_INDEX_CONSTRAINT_NOT_NULL);
            end;

            if iaUnique in CCDef.IndexAttrs then
            begin
              Assert(ptPrevious = Succ(ptNext));
              for Pos := ptNext to ptPrevious do
              begin
                OtherFields := nil;
                OtherNode := Index.Locate(abNext, Pos, IPin.INode);

                if Assigned(OtherNode) then
                begin
                  //No pinning with row here.
                  Assert(Assigned(OtherNode.Pin));
  {$IFOPT C+}
                  Assert(TObject(OtherNode.Pin) is PMemDBIndexPin);
  {$ENDIF}
                  Other := PMemDbIndexPin(OtherNode.Pin).PinnedItem;

                  Assert(Assigned(Other));
                  Assert(Other is TMemRowFields);
                  OtherFields := Other as TMemRowFields;
                  //We've checked compact, sparse offsets all the same.
                end;
                if Assigned(OtherFields) then
                begin
                  if SameLayoutFieldsSame(CurFields, OtherFields, CompactOffsets) then
                  begin
                    if not (AnyFieldsNull(CurFields, CompactOffsets)) then
                    raise EMemDBConsistencyException.Create(S_INDEX_CONSTRAINT_UNIQUE);
                  end;
                end;
              end; //Next/prev check.
            end; //Unique attr set..
          end; //Got IPin for index.
        finally
          if Assigned(IPin) then
          begin
            Assert(Assigned(Row));
            Row.ReleaseIndexPinOutsideLock(IPin, Index.NodeCache);
          end;
        end;

        FCPRows.GetAnotherItem(IRec);
      end; //Round all rows.
    finally
      ListTmp.Free;
    end;
  end; //Index has attrs.
  result := nil;
end;

function TTidLocal.ThrottleBuildCheckPartialInternalIndexParallel(Ref1, Ref2: pointer): pointer;
begin
  FParentTable.FParentDB.FIndexThrottle.Acquire;
  try
    result := BuildCheckPartialInternalIndexParallel(Ref1, Ref2);
  finally
    FParentTable.FParentDB.FIndexThrottle.Release;
  end;
end;

function TTidLocal.BuildCheckPartialInternalIndexParallel(Ref1, Ref2: pointer): pointer;
var
  Index: TMemDBIndexInternal;
  IRec: TItemRec;
  Row: TMemDBRow;
  Cur,Nxt: TMemDBStreamable;
  IPin: PMemDBIndexPin;
  NewINode: TMemDbIndexLeafGeneric;
  Added, Changed, Deleted, Null: boolean;
  Ret: boolean;
  ListTmp: TList;

begin
  //First, index modification:
  Index := FParentTable.FMasterInternalIndex;
  Index.RootToNext; //All manipulation here in abNext copy of index.

  //TidLocal row set will not change under commit lock.
  ListTmp := nil;
  try
    Index.PushLargeCache(CalcLargeCacheSize);

    IRec := FCPRows.GetAnItem;
    while Assigned(IRec) do
    begin
      Row := IRec.Item as TMemDBRow;

      if Row.AnyChangesForTid(self.FTid, nil) then
      begin //Save ourselves unnecessary index traversal.

        Cur := Row.GetCurUnderCommitLock;
        Nxt := Row.GetNext(FTid);
        Row.ChangeFlagsFromPinned(Cur, Nxt, Added, Changed, Deleted, Null);

        if Changed or Deleted then
        begin
          IPin := GetIPinForIndex(Row, Index, abNext, ListTmp);
          try
            if not Assigned(IPin) then
                raise EMemDBInternalException.Create(S_ERROR_FINDING_PIN_FOR_INTERNAL_INDEX_REMOVE);
            if IPin.PinnedItem <> Cur then
              raise EMemDBInternalException.Create(S_INTERNAL_ERROR_EVOLVING_INTERNAL_1);
            Ret := Index.Remove(abNext, IPin.INode);
            if not Ret then
              raise EMemDBInternalException.Create(S_ERROR_MODIFYING_INTERNAL_INDEX_REMOVE);
          finally
            Row.ReleaseIndexPinOutsideLock(IPin, Index.NodeCache);
          end;
        end
        else if Added or Null then
        begin
  {$IFOPT C+}
          IPin := GetIPinForIndex(Row, Index, abNext, ListTmp);
          try
            if Assigned(IPin) then
              raise EMemDBInternalException.Create(S_ERROR_UNEXPECTED_PIN_FOR_INTERNAL_INDEX_REMOVE);
          finally
            Row.ReleaseIndexPinOutsideLock(IPin, Index.NodeCache);
          end;
  {$ENDIF}
        end;

        if Added or Changed then
        begin
          NewINode := TMemDBInternalIndexLeaf.Create;
          try
            if not Row.PinForIndex(FTid, abNext, NewINode) then
              raise EMemDBInternalexception.Create(S_ERROR_PINNING_INTERNAL_INDEX_ADD);

            if not Index.Add(abNext, NewINode) then
              raise EMemDBInternalexception.Create(S_ERROR_MODIFYING_INTERNAL_INDEX_ADD);
          finally
            NewINode.Release; //Will unpin if necessary.
          end;
        end;
      end;
      FCPRows.GetAnotherItem(IRec);
    end; //Assigned IRec.
  finally
    ListTmp.Free;
  end;
  result := nil;
end;

procedure TTidLocal.BuildCheckPartialIndexes(Opts:TOptimizeSet);

var
  i: integer;
  PartialIndex: boolean;

  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;

begin
  //Re-asses opts, depending on how many indexes we actually need to build
  //in parallel.
  PCount := 0;
  //UIdxs.
  for i := 0 to Pred(FParentTable.FMasterIndexes.Count) do
  begin
    if not FIndexingChangeRequired then
      Inc(PCount)
    else
    begin
      Assert(i < Length(FIndexChangesets));
      if  FIndexChangesets[i]
        * [ictAdded, ictDeleted, ictChangedFieldNumber] = [] then
        Inc(PCount);
    end;
  end;
  //IntIdx.
  if not FIndexingChangeRequired then
    Inc(PCount)
  else
  begin
    if FInternalIndexChangeset = [] then
      Inc(PCount);
  end;
  if PCount <= 1 then
    Exclude(Opts, optIndexEvolveParallel);
  PCount := 0;
  //Opt re-assesment done.

  if OptApplies(optIndexEvolveParallel, Opts) then
    ParallelInit(Handlers, Refs1, refs2, Excepts, Rets, PCount);

  for i := 0 to Pred(FParentTable.FMasterIndexes.Count) do
  begin
    if not FIndexingChangeRequired then
      PartialIndex := true
    else
    begin
      Assert(i < Length(FIndexChangesets));
      PartialIndex := FIndexChangesets[i]
        * [ictAdded, ictDeleted, ictChangedFieldNumber] = [];
    end;
    if PartialIndex then
    begin
      if OptApplies(optIndexEvolveParallel, Opts) then
        ParallelAddHandler(ThrottleBuildCheckPartialIndexParallel, Pointer(i), nil,
          Handlers, Refs1, Refs2, Excepts, Rets, PCount)
      else
        BuildCheckPartialIndexParallel(Pointer(i), nil);
    end; //Partial index.
  end; //Go thru master indexes.

  //Now do the internal index.

  //More of the same except the types are different, and no validation.
  //Still have to remove, reinsert in change case, because underlying
  //pinned data has changed.

  if not FIndexingChangeRequired then
    PartialIndex := true
  else
  begin
    PartialIndex := FInternalIndexChangeset = [];
  end;
  if PartialIndex then
  begin
    if OptApplies(optIndexEvolveParallel, Opts) then
      ParallelAddHandler(ThrottleBuildCheckPartialInternalIndexParallel, nil, nil,
        Handlers, Refs1, Refs2, Excepts, Rets, PCount)
    else
      BuildCheckPartialInternalIndexParallel(nil, nil);
  end;

  if OptApplies(optIndexEvolveParallel, Opts) and (PCount > 0) then
    ExecParallel(Handlers, Refs1, refs2, Excepts, Rets, @MemDBXlateExceptions);
end;

procedure TTidLocal.IndexCommit(Ctxt: TTXLocalContext);
var
  i: integer;
  AddOrRebuild: boolean;
  Delete: boolean;
  Index: TMemDbIndex;
begin
  if FIndexingChangeRequired then
  begin
    //User indices.
    for i := 0 to Pred(Length(FIndexChangesets)) do
    begin
      //Index swizzling done here in sparse changeset array space.

      AddOrRebuild := FIndexChangesets[i] * [ictAdded, ictChangedFieldNumber] <> [];
      Delete := FIndexChangesets[i] * [ictDeleted] <> [];
      Assert(not (AddOrRebuild and Delete));
      if AddOrRebuild then
      begin
        //Local index copies always sparse.
        Assert(FNewBuildIndices.Count > i);
        if FParentTable.FMasterIndexes.Count <= i then
          FParentTable.FMasterIndexes.Count := Succ(i); //Extend if needed.

        //Swizzle new index onto master index copies.
        Assert(Assigned(FNewBuildIndices[i]));
        //At this point we should always use final offsets to fields in index:
        //The index might get "evolved" in the normal "nothing unusual" case,
        //but the rows are re-marked sparse because of field rearrangements
        //*which do not affect this specific index any more*.
        Index := (FNewBuildIndices[i] as TMemDBIndex);
        Index.SparseFieldOffsets := Index.FinalFieldOffsets;

        //FMasterIndexes might have a previous index here on re-build.
        Index := FParentTable.FMasterIndexes[i] as TMemDBIndex; //Old index to swizzle off.
        FParentTable.FMasterIndexes[i] := FNewBuildIndices[i];
        FNewBuildIndices[i] := Index;
      end
      else if Delete then
      begin
        //Master indexes temporarily sparse...
        Assert(FParentTable.FMasterIndexes.Count > i);
        Assert(FNewBuildIndices.Count > i);
        //Swizzle old master index onto local list for later destruction.
        Assert(not Assigned(FNewBuildIndices[i]));
        Assert(Assigned(FParentTable.FMasterIndexes[i]));

        FNewBuildIndices[i] := FParentTable.FMasterIndexes[i];
        FParentTable.FMasterIndexes[i] := nil;
      end
      else
      begin
        //No large scale manipulation, commit index to next iteration.
        Index := FParentTable.FMasterIndexes[i] as TMemDbIndex;

        Index.CommitNextToRoot(true);
        (Ctxt as TXTransactionLocalContext).AddCache(Index.PopLargeCache);
      end;

    end;
    //And pack master indexes.
    FParentTable.FMasterIndexes.Pack;

    //Internal index.
    AddOrRebuild := FInternalIndexChangeset * [ictAdded] <> [];
    Assert(FInternalIndexChangeset * [ictChangedFieldNumber] = []);
    Delete := FInternalIndexChangeset * [ictDeleted] <> [];
    Assert(not (AddOrRebuild and Delete));

    if AddOrRebuild then
    begin
      Assert(not Assigned(FParentTable.FMasterInternalIndex));
      Assert(Assigned(FInternalIndexCopy));

      FParentTable.FMasterInternalIndex := FInternalIndexCopy;
      FInternalIndexCopy := nil;
    end
    else if Delete then
    begin
      Assert(Assigned(FParentTable.FMasterInternalIndex));
      Assert(Assigned(FInternalIndexCopy));
      Assert(not Assigned(FTmpDeleting));

      FTmpDeleting := FParentTable.FMasterInternalIndex;
      FParentTable.FMasterInternalIndex := nil;
    end
    else
    begin
      //If past final commit, master internal index has been de-reffed,
      //although local clones possibly exist).

      //However, in such cases, we expect that we can't get another indexing change,
      //because at least pre-commit should have detected meta out of date.
      //Hence this assertion in debug build.
      //For release build, we'll just check whether index assigned.
      Assert(Assigned(FParentTable.FMasterInternalIndex));
      if Assigned(FParentTable.FMasterInternalIndex) then
      begin
        FParentTable.FMasterInternalIndex.CommitNextToRoot(true);
        (Ctxt as TXTransactionLocalContext).AddCache(FParentTable.FMasterInternalIndex.PopLargeCache);
      end;
    end;
  end
  else //No indexing change required.
  begin
    for i := 0 to Pred(FParentTable.FMasterIndexes.Count) do
    begin
      Index := FParentTable.FMasterIndexes[i] as TMemDbIndex;

      Index.CommitNextToRoot(true);
      (Ctxt as TXTransactionLocalContext).AddCache(Index.PopLargeCache);
    end;
    //If deleted table, then we can get here, and have no master internal
    //index (removed from table at final commit, local clones may exist).
    if Assigned(FParentTable.FMasterInternalIndex) then
    begin
      FParentTable.FMasterInternalIndex.CommitNextToRoot(true);
      (Ctxt as TXTransactionLocalContext).AddCache(FParentTable.FMasterInternalIndex.PopLargeCache);
    end;
  end;
end;

procedure TTidLocal.IndexRollback(Ctxt: TTXLocalContext);
var
  i: integer;
  Index: TMemDBIndex;
begin
  Assert(Assigned(FParentTable.FMasterIndexes));
  for i := 0 to Pred(FParentTable.FMasterIndexes.Count) do
  begin
    Index := FParentTable.FMasterIndexes.Items[i] as TMemDBIndex;

    Index.DiscardNext(true);
    (Ctxt as TXTransactionLocalContext).AddCache(Index.PopLargeCache);
  end;
  //Master internal index not always assigned in rollback case (new index build).
  if Assigned(FParentTable.FMasterInternalIndex) then
  begin
    FParentTable.FMasterInternalIndex.DiscardNext(true);
    (Ctxt as TXTransactionLocalContext).AddCache(FParentTable.FMasterInternalIndex.PopLargeCache);
  end;
  //Else new build master index not swizzled on yet, TidLocal destroy will clean it up.
end;

procedure TTidLocal.RowLocalPreCommit(Opts: TOptimizeSet; const Compat: TMemDBCompatOptions);
var
  IRec: TItemRec;
  Row: TMemDBRow;
  Cur, Nxt: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
  AddAcc, ChangeAcc, DelAcc: boolean;
begin
  //Commit only serialisation: No rows/entities conflicting
  //will be *committed*
  //Differs from guaranteed serial, which also guarantees
  //no concurrent insertions into datastructures, even for temp/non-commited
  //items.
  if not (optCommitOnlySerial in Opts) then
  begin
    //No locking, this is TidLocal.
    AddAcc := false;
    ChangeAcc := false;
    DelAcc := false;

    IRec := FCPRows.GetAnItem;
    while Assigned(IRec) do
    begin
      Row := IRec.Item as TMemDBRow;
      //Re pre-commit handles out of date pinning.
      Row.PreCommit(FTid, pcpTables, [], Compat, nil);

      if Row.AnyChangesForTid(FTid, nil) then
      begin
        //Determine row change based on actual change from Current -> Next which will occur.
        Cur := Row.GetCurUnderCommitLock;
        Nxt := Row.GetNext(FTid);
        Row.ChangeFlagsFromPinned(Cur, Nxt, Added, Changed, Deleted, Null);
        AddAcc := AddAcc or Added;
        ChangeAcc := ChangeAcc or Changed;
        DelAcc := DelAcc or Deleted;
      end;
      FCPRows.GetAnotherItem(IRec);
    end;
    FParentTable.HandleRowProhibitOp(FTid, AddAcc, ChangeAcc, DelAcc);
  end;
end;

procedure TTidLocal.PreCommit(Opts: TOptimizeSet; const Compat: TMemDBCompatOptions);
begin
  //Check we haven't added / changed rows on the basis of out of date metadata.
  //Pre-commit checks on metadata will check conflicts on itself.
  if self.DataChanged then
    FParentTable.Metadata.RequireCurrentAtomic(FTid);

  //Check up-to-dateness of Nxt, Pins.
  RowLocalPreCommit(Opts, Compat);
  //Table row count for null cases and deleted fields.
  CheckTableRowCount;
  //Check structure of changes rows, however that happened.
  CheckChangedRowStructure;
  //Indexes not rebuit / revalidated.
  BuildCheckPartialIndexes(Opts);
end;

procedure TTidLocal.Commit;
var
  Row, LastRow: TMemDBRow;
  IRec: TITemRec;
begin
  //Commit all rows, changed or pinned (clears pins).
  LastRow := nil;
  IRec := FCPRows.GetAnItem;
  while Assigned(IRec) do
  begin
    Row := IRec.Item as TMemDBRow;
    Assert(Row <> LastRow); //Just check the commit is removing things as it should.
    Row.Commit(FTid, ccpData, [], nil);
    LastRow := Row;
    IRec := FCPRows.GetAnItem;
  end;

  FDataChanged := false;
  FLayoutChangeRequired := false;
end;

procedure TTidLocal.Rollback;
var
  Row, LastRow: TMemDBRow;
  IRec: TITemRec;
begin
  //Rollback all rows, changed or pinned (clears pins).
  LastRow := nil;
  IRec := FCPRows.GetAnItem;
  while Assigned(IRec) do
  begin
    Row := IRec.Item as TMemDBRow;
    Assert(Row <> LastRow); //Just check the rollback is removing things as it should.
    Row.Rollback(FTid, rbpDelayedRollback, [], nil);
    LastRow := Row;
    IRec := FCPRows.GetAnItem;
  end;
  FDataChanged := false;
  FLayoutChangeRequired := false;
end;


function TTidLocal.GetUserIndexRoot(var Idx: TMemIndexDef; IdxName: string): TMemDBIndexGeneric;
var
  AbsIndex: integer;
begin
  //Indexes are consistent with pinned current metadata.
  if Length(IdxName) > 0 then
  begin
    Idx := META_IndexByName(abCurrent, IdxName, AbsIndex, PinEvolve);
    Assert(Assigned(Idx) = (AbsIndex >= 0));
    Assert(AbsIndex < FLocalIndexCopies.Count);
    if Assigned(Idx) then
      result := FLocalIndexCopies.Items[AbsIndex] as TMemDbIndex
    else
      result := nil;
  end
  else
  begin
    Idx := nil;
    result := FInternalIndexCopy;
  end;
end;

function TTidLocal.UserMoveToRowByIndexRoot(IRoot: TMemDbIndexGeneric;
                                  Cursor: TMemDBCursor;
                                  Pos: TMemAPIPosition): TMemDbCursor;
var
  Row: TMemDBRow;
  IRec: TItemRec;
  INode, TmpAlias: TMemDbIndexLeafGeneric;
  IPin: PMemDbIndexPin;
  RetryPos: TMemApiPosition;
  Retry: boolean;
  ListTmp: TList;

begin
  case Pos of
    ptFirst: RetryPos := ptNext;
    ptLast: RetryPos := ptPrevious;
    ptNext, ptPrevious: RetryPos := Pos;
  else
    raise EMemDBInternalException.Create(S_MOVE_ROW_NOT_VALID_POSITION);
  end;
  Row := nil;
  if not Assigned(IRoot) then
  begin
    INode := nil;
    //TODO - Not do all traversal / skipping of NULL under master row lock?
    //It's not expensive until someone deletes a lot of rows...
    FParentTable.FMasterRowLock.Acquire;
    try
      case Pos of
        ptFirst: begin
          IRec := FParentTable.FMasterRowList.GetAnItem;
        end;
        ptLast: begin
          IRec := FParentTable.FMasterRowList.GetLastItem;
        end;
        ptNext: begin
          if not (Assigned(Cursor) and Assigned(Cursor.Row)) then
            raise EMemDBAPIException.Create(S_API_NEXT_PREV_REQUIRES_CURRENT_ROW);
          IRec := Cursor.Row.FMasterRec;
          FParentTable.FMasterRowList.GetAnotherItem(IRec);
        end;
        ptPrevious: begin
          if not (Assigned(Cursor) and Assigned(Cursor.Row)) then
            raise EMemDBAPIException.Create(S_API_NEXT_PREV_REQUIRES_CURRENT_ROW);
          IRec := Cursor.Row.FMasterRec;
          FParentTable.FMasterRowList.GetPreviousItem(IRec);
        end;
        //ptInvalid won't happen here.
      end;
      //If the IRec is NULL, then we really are done searching.
      Retry := Assigned(IRec);
      while Retry do
      begin
        Row := IRec.Item as TMemDBRow;
        Retry := not Row.PinForCursor(FTid);
        //TODO - Number of acceptable retries?
        if Retry then
        begin
          //OK, no luck with that one, try next along the line.
          case RetryPos of
            ptNext: FParentTable.FMasterRowList.GetAnotherItem(IRec);
            ptPrevious: FParentTable.FMasterRowList.GetPreviousItem(IRec);
          else
            Assert(false);
          end;
          Retry := Assigned(IRec);
        end;
      end;
    finally
      FParentTable.FMasterRowLock.Release;
    end;
    if not Assigned(IRec) then
      Row := nil;
  end
  else
  begin
    ListTmp := nil;
    INode := nil;
    try
      //Traversal by index, even internal index.
      case Pos of
        ptFirst, ptLast: ;//INode NIL is "origin point to start from".
        ptNext, ptPrevious: begin
          if not (Assigned(Cursor) and Assigned(Cursor.Row)) then
            raise EMemDBAPIException.Create(S_API_NEXT_PREV_REQUIRES_CURRENT_ROW);
          //INode initially NIL.
          if Cursor.IterIndex = IRoot then
          begin
            //Treat the INode as a hint, not as gospel.
            if Assigned(Cursor.IterInode) and
               IRoot.CheckNonAliasedPresent(abCurrent, Cursor.IterInode, TmpAlias) then
              INode := Cursor.IterInode;
          end;

          if not Assigned(INode) then
          begin
            //OK, we need to go on a hunt for it.
            IPin := GetIPinForIndex(Cursor.Row, IRoot, abCurrent, ListTmp);
            if not Assigned(IPin) then
              raise EMemDBException.Create(S_NEXT_PREV_BY_IDX_INODE_FIND_FAILED);
              //Can be deleted by other API object in same transaction ...

            INode := IPin.INode;
            Cursor.Row.ReleaseIndexPinOutsideLock(IPin, nil); //Not caching user ops yet.

            //We know the tree we're looking for is not ephemeral form our point of view
            //so can release IPin here.
          end;
          Assert(Assigned(INode)); // Agrees with assigned of cursor pos.
        end;
      else
        raise EMemDBInternalException.Create(S_MOVE_ROW_NOT_VALID_POSITION);
      end;

      //Have our INode, do the initial Next/Prev.
      INode := IRoot.Locate(abCurrent, Pos, INode);
      Retry := Assigned(INode);
      while Retry do
      begin
        Row := INode.Row as TMemDBRow;
        IRec := Row.FMasterRec;
        Retry := not Row.PinForCursorFromInode(FTid, INode, pinEvolve);
        //TODO - Number of acceptable retries?
        if Retry then
        begin
          INode := IRoot.Locate(abCurrent, RetryPos, INode);
          Retry := Assigned(INode);
        end;
      end;
    finally
      ListTmp.Free;
    end;
    if not Assigned(INode) then
    begin
      Row := nil;
      IRec := nil;
    end;
  end;

  Assert(Assigned(IRec) = Assigned(Row));
  if Assigned(Row) then
  begin
    //New row just been pinned. Always allocate new cursor.
    result := TMemDbCursor.Create;
    result.SetFields(FTid, Row, INode, IRoot, RetryPos, self);
    result.SetPinned;
  end
  else
    result := nil;
end;

function TTidLocal.UserFindRowByIndexRoot(IndexDef: TMemIndexDef;
                                FieldDefs: TMemFieldDefs;
                                FieldAbsIdxs: TFieldOffsets;
                                IRoot: TMemDbIndex;
                                const DataRecs: TMemDbFieldDataRecs;
                                _Near: boolean): TMemDbCursor;
var
  i: integer;
  SV: TMemDBIndexSearchVal;
  ILeaf: TMemDBIndexLeaf;
  Cursor, NewCursor: TMemDBCursor;
  Row: TMemDBRow;
  Cur: TMemTableMetadataItem;
  AllFieldDefs: TMemStreamableList;
  RowFields: TMemStreamableList;
  S: TMemDBStreamable;
  BufSel: TABSelType;
  RetryPos: TMemAPIPosition;

begin
  if not Assigned(IRoot) then
    raise EMemDbInternalException.Create(S_API_SEARCH_NO_INDEX_SPECIFIED);

  if (Length(FieldDefs) <> Length(DataRecs)) or (Length(DataRecs) = 0) then
    raise EMemDbInternalException.Create(S_API_SEARCH_BAD_FIELD_COUNT);
    //Internal, should have been spotted before now.
  for i := 0 to Pred(Length(FieldDefs)) do
  begin
    Assert(FieldDefs[i].FieldIndex = FieldAbsIdxs[i]); //No delete sentinels, fields compact.
    if not (FieldDefs[i].FieldType in IndexableFieldTypes) then
      raise EMemDBInternalException.Create(S_INDEX_BAD_FIELD_TYPE);
    if DataRecs[i].FieldType <> FieldDefs[i].FieldType then
      raise EMemDBAPIException.Create(S_API_SEARCH_VAL_BAD_TYPE);
  end;
  SV := TMemDbIndexSearchVal.Create;
  Cursor := nil;
  NewCursor := nil;
  result := nil;
  try
    SV.FFieldSearchVals := CopyDataRecs(DataRecs);
    if _Near then
      ILeaf := IRoot.FindNear(abCurrent, SV)
    else
      ILeaf := IRoot.Find(abCurrent, SV);
    if Assigned(ILeaf) then
    begin
      Row := ILeaf.Row as TMemDBRow;

      S := META_PinCurrent(pinEvolve);
      if NotAssignedOrSentinel(S) then
        raise EMemDBInternalException.Create(S_NAV_TABLE_METADATA_NOT_COMMITED);
      Cur := S as TMemTableMetadataItem;
      AllFieldDefs := Cur.FieldDefs;

      Cursor := TMemDBCursor.Create;
      Cursor.SetFields(FTid, Row, ILeaf, IRoot, ptNext, self);
      if Row.PinForCursorFromInode(FTid, ILeaf, pinEvolve) then
      begin
        Cursor.SetPinned;

        //Do not need to check field defs etc, will be done by subsequent read.
{$IFOPT C+}
        //Unless debug build, in which case, check here for sanity.
        if not Cursor.Row.CheckFormatAgainstMetaDefs(
          FTid, abLatest, AllFieldDefs, pinEvolve) then
          raise EMemDBConcurrencyException.Create(S_TABLE_FORMAT_CONCURRENTLY_CHANGED_NAV_0);

        S := Cursor.Row.GetPinLatest(FTid, BufSel, pinEvolve);
        if NotAssignedOrSentinel(S) then
          raise EMemDbInternalException.Create(S_ROW_DELETED_NAV_0); //This should have been caught earlier.
        RowFields := S as TMemStreamableList;

        if not (_Near or SearchValFieldsSame(DataRecs, RowFields, FieldAbsIdxs)) then
          raise EMemDBInternalException.Create(S_FIELDS_DONT_MATCH_IN_SEARCH);
{$ENDIF}
        result := Cursor;
        Cursor := nil;
      end
      else
      begin
        //Pin failed. Try to pin adjacent, but need to check format is as expected
        //and that all fields are the same for it to be a good find.
        Assert(ptPrevious = Succ(ptNext));
        for RetryPos := ptNext to ptPrevious do
        begin
          //Unfortunately, this means that when doing EdgeByIndex, we might
          //end up traversing back and forth a bit, but c'est la vie.

          //Move to row pins from INode, so no extra checking here.
          NewCursor := UserMoveToRowByIndexRoot(IRoot, Cursor, RetryPos);
          if Assigned(NewCursor) then
          begin
            if not NewCursor.Row.CheckFormatAgainstMetaDefs(
              FTid, abLatest, AllFieldDefs, pinEvolve) then
              raise EMemDBConcurrencyException.Create(S_TABLE_FORMAT_CONCURRENTLY_CHANGED_NAV_1);

            S := NewCursor.Row.GetPinLatest(FTid, BufSel, pinEvolve);
            if NotAssignedOrSentinel(S) then
              raise EMemDbInternalException.Create(S_ROW_DELETED_NAV_1); //This should have been caught earlier.
            RowFields := S as TMemStreamableList;
            if _Near or SearchValFieldsSame(DataRecs, RowFields, FieldAbsIdxs) then
            begin
              result := NewCursor;
              NewCursor := nil;
              exit;
            end;
          end;
          //OK, need to go round the loop one more time.
          NewCursor.Free;
          NewCursor := nil;
        end; //retry direction.
      end; //initial pin worked.
    end;
  finally
    SV.Release;
    Cursor.Free;
    NewCursor.Free;
  end;
end;

function TTidLocal.UserDeleteRow(Cursor: TMemDbCursor; AutoInc: boolean): TMemDBCursor;
var
  Tmp: TMemDBCursor;
begin
  Tmp := nil;
  Result := nil;
  try
    if not Assigned(Cursor) then
      raise EMemDbInternalException.Create(S_CURSOR_NOT_ASSIGNED_AT_DELETE);
    Assert(Assigned(Cursor.Row));
    if AutoInc then
    begin
      Tmp := UserMoveToRowByIndexRoot(Cursor.FIterIndex, Cursor, Cursor.FIterInc);
      //Removal will likely invalidate INode hint, so nil it here for prevention of
      //confusion.
      if Assigned(tmp) then
      begin
        result := TMemDBCursor.Create;
        result.SetFields(Tmp.PinTid, Tmp.Row, nil, Tmp.IterIndex, Tmp.IterInc, tmp.TidLocal);
        if Tmp.DataPinned then
          result.SetPinned;
      end
      else
        result := nil;
    end;
    try
      //Unfortunately data is immutable whilst indexed.
      Cursor.Row.RemoveFromLocalIndices(self);
      //If delete fails, do not reinsert - rollback txion.
      Cursor.Row.Delete(FTid);
    except
      //Unfortunately have to alloc new cursor before delete.
      result.Free;
      raise;
    end;
  finally
    Tmp.Free;
  end;
end;

function TTidLocal.UserWriteRowData(Cursor:TMemDbCursor; FieldList: TMemStreamableList): TMemDBCursor;
var
  Appending: boolean;
  Row: TMemDBRow;
  Next: TMemDBStreamable;
  NewData: TMemRowFields;
  Guid: TGuid;
  CurMeta: TMemTableMetadataItem;
  PinOK: boolean;
begin
  Appending := not Assigned(Cursor);
  Assert(Assigned(FieldList));
  //I am in TidLocal, so atomic Meta/Index pin has already happened.

  CurMeta := META_PinCurrent(pinEvolve) as TMemTableMetadataItem;
  //Should already have been checked at API layer, but double check here.
  if not TMemDBRow.StaticCheckFormatAgainstMeta(FieldList, CurMeta) then
    raise EMemDBInternalException.Create(S_FIELDS_NOT_SAME_AS_META_WRITING);
  result := nil;
  if Appending then
  begin
    CreateGUID(Guid);
    Row := TMemDBRow.Create;
    Row.Init(FParentTable, Guid);
    NewData := TMemRowFields.Create;
    NewData.Sparse := false; //Running off current meta fields.
    NewData.DeepAssign(FieldList);
    Row.DirectSetNext(FTid, NewData);
    Row.FProxy.Release;

    Row.AddToLocalIndices(self);

    try
      result := TMemDBCursor.Create;
      result.SetFields(FTid, Row, nil, nil, ptInvalid, self);
      PinOK := Row.PinForCursor(FTid);
      Assert(PinOK);
      result.SetPinned;
    except
      result.Free;
      raise;
    end;
  end
  else
  begin
    Row := Cursor.Row; //Already Pinned.
    if not Assigned(Row) then
      raise EMemDbInternalException.Create(S_CURSOR_HAS_NO_ROW_AT_MODIFY);

    //Exceptions in here, do not try to recover, rely on txion rollback.
    //(re-add if no Next might pin wrong revision).
    Row.RemoveFromLocalIndices(self);

    Row.RequestChange(FTid);
    Next := Row.GetNext(FTid);
    Next.DeepAssign(FieldList);

    Row.AddToLocalIndices(self);

    try
      //Similar to existing cursor, but no INode hint.
      result := TMemDBCursor.Create;
      result.SetFields(FTid, Row, nil, Cursor.IterIndex, Cursor.IterInc, self);
      PinOK := Row.PinForCursor(FTid);
      Assert(PinOK);
      result.SetPinned;
    except
      result.Free;
      raise;
    end;
  end;
end;


{ TRowIndexNode }

function TRowIndexNode.CompareItems(OwnItem: TObject; OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode):integer;
var
   Own, Other: TMemDBRow;
begin
{$IFOPT C+}
  Own := OwnItem as TMemDBRow;
  Other := OtherItem as TMemDBRow;
{$ELSE}
  Own := TMemDBRow(OwnItem);
  Other := TMemDBRow(OtherItem);
{$ENDIF}
  result := CompareGuids(Other.FRowID, Own.FRowID);
end;

{ TRowSearchVal }

function TRowSearchVal.CompareItems(OwnItem, OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer;
var
  Other: TMemDBRow;
begin
  Assert(not Assigned(OwnItem));
  Assert(Assigned(OtherItem));
{$IFOPT C+}
  Other := OtherItem as TMemDBRow;
{$ELSE}
  Other := TMemDBROw(OtherItem);
{$ENDIF}
  result := CompareGuids(Other.FRowID, FGuid);
end;

procedure TRowSearchVal.Init(const RowGuid: TGuid);
begin
  FGuid := RowGuid;
end;

{ TMemDBTablePersistent }

// AddAllRowProhibitForTableMod:
// For correctness, could prevent add and let row-by-row checking
// catch the conflict, but this is here because we want
// to abort the other transaction, and not let tiny modifications
//  stop a big format change: let the administrative ops override the
//  user ops in this case, so prohibit all other mods to table data.
function TMemDBTablePersistent.AddAllRowProhibitForTableMod(const Tid:TTransactionId): boolean;
begin
  //Must serialise against all commit lock actions - both the check in
  //pre-commit and subsequent row changes in commit.
  result := AddRowProhibitLock(Tid, true, true, true, true);
end;

function TMemDBTablePersistent.AddRowAddProhibitForSerialisable(const Tid: TTransactionId): boolean;
begin
  //Row changes caught by individual row checking.
  result := AddRowProhibitLock(Tid, true, false, false, false);
end;

function TMemDBTablePersistent.AddRowProhibitLock(const Tid: TTransactionId;
  ProhibitAdd, ProhibitChange, ProhibitDelete, AbortOther: boolean): boolean;
var
  Lock: PRowChangeLock;
begin
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
{$ENDIF}
  FMasterRowLock.Acquire;
  try
    Lock := PRowChangeLock(FRowChangeLocks.FLink.Owner);
    while Assigned(Lock) do
    begin
      if (Lock.Tid = Tid) and (Lock.AbortOther = AbortOther) then
      begin
        result := false;
        Lock.ProhibitAdd := Lock.ProhibitAdd or ProhibitAdd;
        Lock.ProhibitChange := Lock.ProhibitChange or ProhibitChange;
        Lock.ProhibitDelete := Lock.ProhibitDelete or ProhibitDelete;
        exit;
      end;
      Lock :=  PRowChangeLock(Lock.FSiblings.FLink.Owner);
    end;
    result := true;
    Lock := NewRowProhibitLock;
    Lock.ProhibitAdd := ProhibitAdd;
    Lock.ProhibitChange := ProhibitChange;
    Lock.ProhibitDelete := ProhibitDelete;
    Lock.AbortOther := AbortOther;
    Lock.Tid := Tid;
    DLListInsertTail(@FRowChangeLocks, @Lock.FSiblings);
  finally
    FMasterRowLock.Release;
  end;
end;

procedure TMemDBTablePersistent.CheckRowProhibitOps(const Tid: TTransactionId);
var
  Lock: PRowChangeLock;
begin
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
{$ENDIF}
  FMasterRowLock.Acquire;
  try
    Lock := PRowChangeLock(FRowChangeLocks.FLink.Owner);
    while Assigned(Lock) do
    begin
      if (Lock.Tid = Tid) and
         (not Lock.AbortOther) and
         (Lock.NeedAbort) then
        raise EMemDBConcurrencyException.Create(S_MODIFIED_CONCURRENT_ROW_OP2);
      Lock :=  PRowChangeLock(Lock.FSiblings.FLink.Owner);
    end;
  finally
    FMasterRowLock.Release;
  end;
end;

procedure TMemDBTablePersistent.HandleRowProhibitOp(const Tid: TTRansactionId;
                              Added, Changed, Deleted: boolean);
var
  Lock: PRowChangeLock;
begin
{$IFDEF DBG_UNDER_COMMIT_LOCK}
    Assert(DbgUnderCommitLock > 0);
{$ENDIF}
  FMasterRowLock.Acquire;
  try
    Lock := PRowChangeLock(FRowChangeLocks.FLink.Owner);
    while Assigned(Lock) do
    begin
      if Lock.Tid <> Tid then
      begin //Locks involve operations in other txions.
        if (Lock.ProhibitAdd and Added) or
           (Lock.ProhibitChange and Changed) or
           (Lock.ProhibitDelete and Deleted) then
        begin
          //We are doing something that some other transaction cannot allow
          //concurrently.
          if Lock.AbortOther then
            raise EMemDBConcurrencyException.Create(S_MODIFIED_CONCURRENT_ROW_OP)
          else
            Lock.NeedAbort := true;
        end;
      end;
      Lock :=  PRowChangeLock(Lock.FSiblings.FLink.Owner);
    end;
  finally
    FMasterRowLock.Release;
  end;
end;

{$IFOPT C+}
function TMemDbTablePersistent.FindRowProhibitLock(const Tid: TTransactionId; AbortOther: boolean): PRowChangeLock;
var
  PLock: PRowChangeLock;
begin
  FMasterRowLock.Acquire;
  try
    PLock := PRowChangeLock(FRowChangeLocks.FLink.Owner);
    while Assigned(PLock) do
    begin
      if (PLock.Tid = Tid) and (PLock.AbortOther = AbortOther) then
      begin
        result := PLock;
        exit;
      end;
      PLock :=  PRowChangeLock(PLock.FSiblings.FLink.Owner);
    end;
  finally
     FMasterRowLock.Release;
  end;
  result := nil;
end;
{$ENDIF}

procedure TMemDBTablePersistent.FindRmRowProhibitLock(const Tid: TTransactionId; AbortOther: boolean);
var
  PLock, NextLock: PRowChangeLock;
begin
  FMasterRowLock.Acquire;
  try
    PLock := PRowChangeLock(FRowChangeLocks.FLink.Owner);
    while Assigned(PLock) do
    begin
      NextLock :=  PRowChangeLock(PLock.FSiblings.FLink.Owner);
      if (PLock.Tid = Tid) and (PLock.AbortOther = AbortOther) then
      begin
        DisposeRowProhibitLock(PLock);
        exit;
      end;
      PLock := NextLock;
    end;
  finally
     FMasterRowLock.Release;
  end;
end;

procedure TMemDBTablePersistent.FindRmRowProhibitLocks(const Tid: TTransactionId);
var
  PLock, NextLock: PRowChangeLock;
begin
  FMasterRowLock.Acquire;
  try
    PLock := PRowChangeLock(FRowChangeLocks.FLink.Owner);
    while Assigned(PLock) do
    begin
      NextLock :=  PRowChangeLock(PLock.FSiblings.FLink.Owner);
      if PLock.Tid = Tid then  //Both abort other and non-abort other.
        DisposeRowProhibitLock(PLock);
      PLock := NextLock;
    end;
  finally
     FMasterRowLock.Release;
  end;
end;

function TMemDbTablePersistent.NewRowProhibitLock: PRowChangeLock;
begin
{$IFDEF USE_TRACKABLES}
  result := TRowChangeLock.Create;
{$ELSE}
  New(Result);
  FillChar(result^, sizeof(result^), 0);
{$ENDIF}
  DLItemInitObj(TObject(result), @result.FSiblings);
end;

procedure TMemDbTablePersistent.DisposeRowProhibitLock(Lock: PRowChangeLock);
begin
  DLListRemoveObj(@Lock.FSiblings);
{$IFDEF USE_TRACKABLES}
  Lock.Free;
{$ELSE}
  Dispose(Lock);
{$ENDIF}
end;


constructor TMemDBTablePersistent.Create;
var
  RV: TIsRetVal;
begin
  inherited;
  FMasterRowLock := TCriticalSection.Create;
  FMasterRowList := TIndexedStoreO.Create;
  RV := FMasterRowList.AddIndex(TRowIndexNode, Pointer(1), false);
  if RV <> rvOK then
    raise EMemDBInternalException.Create(S_INTERNAL_INDEXING_ERROR);

  FTidLocalLock := TCriticalSection.Create;
  FMasterIndexes := TReffedList.Create;
  //Master internal index not always assigned before initial build.
  DLItemInitList(@FTidLocalStructures);
  DlItemInitList(@FRowChangeLocks);
  FMetadata := TMemDbTableMetadata.Create;
end;

function TMemDBTablePersistent.TableFastTeardown(Ref1, Ref2: pointer):pointer;
var
  Index: TMemDBIndexGeneric;
begin
  FParentDB.FIndexThrottle.Acquire;
  try
    Index := TObject(Ref1) as TMemDBIndexGeneric;
    Index.Release; //Should only need one deref at DB teardown time.
  finally
    FParentDB.FIndexThrottle.Release;
  end;
  result := nil;
end;

destructor TMemDBTablePersistent.Destroy;
var
  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  i: integer;
{$IFNDEF CHECK_TEARDOWN_REFS}
  Row: TMemDBRow;
  IRec: TItemRec;
  RV: TIsRetVal;
{$ENDIF}
begin
  ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);

  //TidLocal structure should always be empty.
  if Assigned(FTidLocalLock) then
  begin
    FTidLocalLock.Acquire;
    try
      Assert(DlItemIsEmpty(@FTidLocalStructures));
    finally
      FTidLocalLock.Release;
    end;
  end;

  //Release indexes first before unceromoniously removing rows underneath them.
  //No fast teardown in failed constructor case.
{$IFNDEF CHECK_TEARDOWN_REFS}
  if FFastTeardown then
  begin
    //TODO - Exception handling cases needs to be considered here.
    //Will not run this path if we've had an out of memory exception.

    try
      for i := 0 to Pred(FMasterIndexes.Count) do
      begin
        Assert(Assigned(FMasterIndexes[i]));
        ParallelAddHandler(TableFastTeardown, FMasterIndexes[i], nil,
          Handlers, Refs1, Refs2, Excepts, Rets, PCount);
        FMasterIndexes[i] := nil;
      end;
      ParallelAddHandler(TableFastTeardown, FMasterInternalIndex, nil,
        Handlers, Refs1, Refs2, Excepts, Rets, PCount);
      Assert(Assigned(FMasterInternalIndex));
      FMasterInternalIndex := nil;

      //Swallow exceptions from within the threads, but before they
      //execute can reasonably recover.
      if PCount > 0 then
        ExecParallel(Handlers, Refs1, Refs2, Excepts, Rets, @MemDBRecordAndSwallowExceptions);
    except
      //Assuming record and swallow has caught all exceptions the thread is likely
      //to raise, we're left with failure to allocate arrays, and failure to
      //start threads.
      for i := 0 to Pred(FMasterIndexes.Count) do
      begin
        if not Assigned(FMasterIndexes[i]) then
        begin
          Assert(i < Length(Refs1));
          FMasterIndexes[i] := TObject(Refs1[i]) as TMemDBIndex;
        end;
      end;
      if not Assigned(FMasterInternalIndex) then
      begin
        Assert(Length(Refs1) = Succ(FMasterIndexes.Count));
        FMasterInternalIndex := TObject(Refs1[FMasterIndexes.Count]) as TMemDBIndexInternal;
      end;
    end;
  end;
{$ENDIF}

  FMasterIndexes.Release;
  FMasterInternalIndex.Release;

  if Assigned(FMasterRowLock) and Assigned(FMasterRowList) then
  begin
  {$IFDEF CHECK_TEARDOWN_REFS}
    //If referencing works correctly, then all should be empty by the time we destroy.
    FMasterRowLock.Acquire;
    try
      Assert(FMasterRowList.Count = 0);
      Assert(DLItemIsEmpty(@FRowChangeLocks));
    finally
      FMasterRowLock.Release;
    end;
  {$ELSE}
    FMasterRowLock.Acquire;
    try
      //Addition locks should be empty (session / txion auto clearup).
      Assert(DLItemIsEmpty(@FRowChangeLocks));

      IRec := FMasterRowList.GetAnItem;
      while Assigned(IRec) do
      begin
        Row := IRec.Item as TMemDBRow;

        //N.B. Ordering here looks a bit nasty.
        //Removing from master list first (because IStore index changes
        //require access to row.
        RV := FMasterRowList.RemoveItem(IRec);
        //If the remove fails, the item stays in the list: raise rather
        //than loop forever on the same item.
        if RV <> rvOK then
          raise EMemDBInternalException.Create(S_INTERNAL_INDEXING_ERROR);

        while Row.FProxy.TryRelease do ;
        //Row does not DCP handle in destructor.

        IRec := FMasterRowList.GetAnItem;
      end;
    finally
      FMasterRowLock.Release;
    end;
  {$ENDIF}
  end;

  FMasterRowList.Free;
  FMasterRowLock.Free;
  FTidLocalLock.Free;
  FMetadata.Free;
  inherited;
  ///And now we can forward an exception if necessary.
  for i := 0 to Pred(Length(Excepts)) do
    if Assigned(Excepts[i].EClass) then
    begin
      MemDBGeneralXlateExceptions(Excepts[i].EClass, Excepts[i].EMsg);
      ParalleliserForwardCommonExceptions(Excepts[i].EClass, Excepts[i].EMsg);
    end;
end;

procedure TMemDBTablePersistent.RowDCPHandleAndForward(Sender: TObject; const Update: TReferenceUpdate);
var
  RefChange: boolean;
  Res: TItemRec;
  RV: TIsRetVal;
  Item: TMemDBRow;
begin
  RefChange := false;
  Assert(Assigned(Sender) and (Sender is TMemDBRow));
  Item := Sender as TMemDBRow;
  if Update.Pre <> Update.Post then
  begin
    if Update.Post then
    begin
      Item.FProxy.AddRef;

      FMasterRowLock.Acquire;
      try
        RefChange := FMasterRowList.Count = 0;
        RV := FMasterRowList.AddItem(Item, Res);
        if RV <> rvOK then
          raise EMemDbInternalException.Create(S_JOURNAL_REPLAY_DUP_INST_ID);
        Item.FMasterRec := Res;
      finally
        FMasterRowLock.Release;
      end;
      if RefChange then
        HandleAddRefForData(self);
    end
    else
    begin
      FMasterRowLock.Acquire;
      try
        RV := FMasterRowList.RemoveItem(Item.FMasterRec);
        if RV <> rvOK then
          raise EMemDbInternalException.Create(S_INTERNAL_INDEXING_ERROR);
        Item.FMasterRec := nil;
        RefChange := FMasterRowList.Count = 0;
      finally
        FMasterRowLock.Release;
      end;
      Item.FProxy.Release;
      
      if RefChange then
        HandleReleaseForData(self);
      //No data, changes, or pins, not ref counted.
    end;
  end;
end;

procedure TMemDBTablePersistent.RowCPTidHandleAndForward(Sender: TObject; const Update: TTidUpdate);
var
  TidLocal: TTidLocal;
begin
  Assert(Assigned(Sender));
  //If any changes.
  if (Update.Changes.Pre <> Update.Changes.Post)
    or (Update.Pins.Pre <> Update.Pins.Post) then
  begin
    //And any of them are more "local changed" than previously
    TidLocal := GetTidLocal(Update.Tid);
    TidLocal.RowCPTidHandle(Sender, Update);
  end;
end;

procedure TMemDBTablePersistent.HandleAddRefForTidLocal(Sender: TObject);
begin
  Assert(Sender is TTidLocal);
  Assert(Assigned(FProxy));
  FProxy.AddRef;
end;

procedure TMemDBTablePersistent.HandleReleaseForTidLocal(Sender: TObject);
begin
  Assert(Sender is TTidLocal);
  Assert(Assigned(FProxy));
  FProxy.Release;
end;

procedure TMemDBTablePersistent.HandleAddRefForData(Sender: TObject);
begin
  Assert(Sender  = Self);
  Assert(Assigned(FProxy));
  FProxy.AddRef;
end;

procedure TMemDbTablePersistent.HandleReleaseForData(Sender: TObject);
begin
  Assert(Sender  = Self);
  Assert(Assigned(FProxy));
  FProxy.Release;
end;

procedure TMemDBTablePersistent.Prepare(const Tid: TTransactionId; Opts:TOptimizeSet; FromScratch: boolean; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetTidLocal(Tid);
  TidLocal.UpdateLayout(pinEvolve);

  //This is unlikely to play well with multiple attempts to commit.
  TidLocal.DataChangePrePrepare := TidLocal.DataChanged;

  if TidLocal.LayoutChangeRequired then
  begin
    if (not FromScratch) then
    begin
      if TidLocal.DataChanged then
        raise EMemDBInternalException.Create(S_DATA_AND_LAYOUT_CHANGE_TO_JOURNAL);
      TidLocal.AdjustTableStructureForMetadata;
    end;

    if TidLocal.FIndexingChangeRequired then
      TidLocal.BuildValidateNewIndexesOutsideCommitLock(Opts, Compat);
  end;
end;

procedure TMemDBTablePersistent.ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  TidLocal: TTidLocal;
  Meta: TMemDBStreamable;
  MetaChange: boolean;
  tmpSelected: TABSelType;
begin
  TidLocal := GetTidLocal(Tid);
  //Prepare has updated layout. ToJournal should be OK,
  //Subsequent PreCommit checks whether is OK.
  MetaChange := FMetadata.AnyChangesForTid(Tid, Ctxt);

  if MetaChange or TidLocal.DataChangePrePrepare then
  begin
    WrTag(Stream, mstTableStart);
    if MetaChange then
      FMetadata.ToJournal(Tid, Stream, Compat, Ctxt)
    else
    begin
      WrTag(Stream, mstTableUnchangedName);
      Meta := Metadata.GetPinLatest(Tid, tmpSelected, pinEvolve);
      WrStreamString(Stream, (Meta as TMemEntityMetadataItem).EntityName);
    end;
    if TidLocal.DataChangePrePrepare then
    begin
      TidLocal.ToJournal(Stream, Compat);
    end;
    WrTag(Stream, mstTableEnd);
  end;
end;

procedure TMemDBTablePersistent.ToScratch(const PseudoTid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  TidLocal:TTidLocal;
  MCur: TMemDBStreamable;
begin
  TidLocal := GetTidLocal(PseudoTid);
  TidLocal.UpdateLayout(pinEvolve);
  //In Entity list if CPTids, however does not guarantee has data.
  //Stream only if current metdata indicates not NULL.
  MCur := FMetadata.GetCurForToScratch(PseudoTid, Ctxt);
  if Assigned(MCur) then
  begin
    WrTag(Stream, mstTableStart);
    FMetadata.ToScratch(PseudoTid, Stream, Compat, Ctxt);
    Assert(TidLocal.FTid = PseudoTid);
    if (Ctxt as TXTransactionLocalContext).AsynchronousCheckpoint then
      TidLocal.ToScratchAsynchronous(Stream, Compat, Ctxt)
    else
      TidLocal.ToScratchSynchronous(Stream, Compat, Ctxt);
    WrTag(Stream, mstTableEnd);
  end;
end;

procedure TMemDBTablePersistent.LookaheadHelper(Stream: TStream;
                                                var MetadataInStream: boolean;
                                                var DataInStream: boolean);
var
  Pos: Int64;
  Tag: TMemStreamTag;
begin
  MetadataInStream := false;
  DataInStream := false;
  Pos := Stream.Position;
  Tag := RdTag(Stream);
  case Tag of
    mstTableUnchangedName, mstTableEnd: ;//Ignore, handled by ordering.
    mstDblBufferedStart: MetadataInStream := true;
    mstIndexedListStart: DataInStream := true;
  else
    raise EMemDBException.Create(S_TABLE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
  end;
  Stream.Seek(Pos, TSeekOrigin.soBeginning);
end;

procedure TMemDBTablePersistent.FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  MetadataInStream, DataInStream: boolean;
  TblName: string;
  TidLocal: TTidLocal;
  Cur: TMemTableMetadataItem;
begin
  ExpectTag(Stream, mstTableStart);
  //Unfortunately, we don't have an up to date view of whether
  //layout change is required at this point, so just have
  //to unstream data anyway.

  TidLocal := GetTidLocal(PseudoTid);
  LookaheadHelper(Stream, MetadataInStream, DataInStream);
  if MetadataInStream then
  begin
    FMetadata.FromJournal(PseudoTid, Stream, Ctxt, ReplayDets);
    TidLocal.UpdateLayout(pinEvolve);
  end
  else
  begin
    ExpectTag(Stream, mstTableUnchangedName);
    TblName := RdStreamString(Stream);
    Cur := Metadata.PinCurrent(PseudoTid, PinEvolve) as TMemTableMetadataItem;
    if CompareStr(TblName, Cur.EntityName) <> 0 then
      raise EMemDBInternalException.Create(S_JOURNAL_REPLAY_NAMES_INCONSISTENT);
  end;
  LookaheadHelper(Stream, MetadataInStream, DataInStream);

  if DataInStream and TidLocal.LayoutChangeRequired then
    raise EMemDbException.Create(S_JOURNAL_DATA_WITH_LAYOUT_CHANGE);

  if DataInStream then
    TidLocal.FromJournal(Stream, ReplayDets);

  ExpectTag(Stream, mstTableEnd);
end;

procedure TMemDBTablePersistent.FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  TidLocal:TTidLocal;
  Newly: boolean;
  CC: TMemDBStreamable;
begin
  FMasterRowLock.Acquire;
  try
    CC := Metadata.GetCurUnderCommitLock;
    if FMetadata.AnyChangesForTid(PseudoTid, Ctxt)
       or Assigned(CC)
       or (FMasterRowList.Count > 0) then
      raise EMemDBInternalException.Create(S_FROM_SCRATCH_REQUIRES_EMPTY_OBJ);

      //Although it looks not necessary, adding this here
      //simplifies the table mod lock checking earlier in this source file.
      Newly := AddAllRowProhibitForTableMod(PseudoTid);
      Assert(Newly);
  finally
    FMasterRowLock.Release;
  end;
  ExpectTag(Stream, mstTableStart);
  TidLocal := GetTidLocal(PseudoTid);
  FMetadata.FromScratch(PseudoTid, Stream, Opts, Ctxt, ReplayDets);
  TidLocal.UpdateLayout(pinEvolve);
  TidLocal.FromScratch(Stream, Opts, ReplayDets);
  ExpectTag(Stream, mstTableEnd);
end;

//Called under MetaIndex lock, possibly also commit lock.
procedure TMemDBTablePersistent.StartTransaction(const Tid: TTRansactionId; Ctxt: TTXLocalContext);
var
  TidLocal: TTidLocal;
begin
  inherited; //Pins metadata inside MetaIndex lock.

  FTidLocalLock.Acquire;
  try
{$IFOPT C+}
    TidLocal := FTidLocalStructures.FLink.Owner as TTidLocal;
    while Assigned(TidLocal) do
    begin
      Assert(TidLocal.FTid <> Tid);
      TidLocal := TidLocal.FTidLocalLinks.FLink.Owner as TTidLocal;
    end;
{$ENDIF}
{$IFOPT C+}
    TidLocal := GetCacheBlockForTid(Tid).TidLocalCache.GetFromCache as TTidLocal;
{$ELSE}
    TidLocal := TTidLocal(GetCacheBlockForTid(Tid).TidLocalCache.GetFromCache);
{$ENDIF}
    if not Assigned(TidLocal) then
    begin
      TidLocal := TTidLocal.Create;
      TidLocal.CreateCachedInternals(Tid);
    end;
    TidLocal.Init(self, Tid);
  finally
    FTidLocalLock.Release;
  end;
  TidLocal.InitialUpdate;

  //If Serialisable then called under both DB commit lock, and also
  //meta index lock, so that master rows guaranteed atomic with state
  //of indices.
  if Tid.Iso >= ilSerialisable then
    AddRowAddProhibitForSerialisable(Tid);
end;

procedure TMemDBTablePersistent.SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint);
var
  TidLocal: TTidLocal;
  TotalRowCount: Int64;
  i: integer;
begin
  TidLocal := GetTidLocal(Tid);
  if Assigned(TidLocal) then
  begin
    if SizeHint.ShouldUpdateLayout then
      TidLocal.UpdateLayout(pinEvolve); //May not be possible to in some rollback cases.

    if Assigned(TidLocal.FIndexHelper) then
    begin
      //I can't remember under what conditions/commit/rollback this is assigned.
      //An estimate is fine for now.
      Inc(SizeHint.TotalIndexes, TidLocal.FIndexHelper.Count);
    end;

    Inc(SizeHint.ChangedRows, TidLocal.ChangedRowCount);
    //OK, now calculate the number of possibly re-indexed rows.
    FMasterRowLock.Acquire;
    try
      TotalRowCount := FMasterRowList.Count;
    finally
      FMasterRowLock.Release;
    end;
    for i := 0 to Pred(Length(TidLocal.FIndexChangesets)) do
    begin
      if TidLocal.FIndexChangesets[i] * [ictAdded, ictChangedFieldNumber] <> [] then
        Inc(SizeHint.IndexBuildRows, TotalRowCount);
    end;
    Inc(SizeHint.TotalRows, TotalRowCount);
  end;
end;

procedure TMemDBTablePersistent.PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  Cur, Next: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
  TidLocal: TTidLocal;
begin
  inherited;

  Cur := Metadata.PinCurrent(Tid, pinFinalCheck);
  Next := Metadata.GetNext(Tid);
  ChangeFlagsFromPinned(Cur, Next, Added, Changed, Deleted, Null);
  if Null then
    exit; //Deleted case, still check all the rows have been deleted.

  CheckRowProhibitOps(Tid);

  //ToJournal / FromJournal has handled the layout change case,
  //which will have created a TidLocal if necessary.
  //All the other row checking can be done there.

  TidLocal := GetTidLocal(Tid);
  //In cases where "current" changes behind our back, better to concurrency check
  //before building / revalidating indices.
  TidLocal.PreCommit(Opts, Compat);
  if TidLocal.FIndexingChangeRequired then
    TidLocal.BuildValidateNewIndexesInsideCommitLock(Opts, Compat);
end;


procedure TMemDBTablePersistent.Commit(const TId: TTransactionId; Phase: TMemDBCommitPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext);
var
  TidLocal: TTidLocal;
begin
  //Assume if metadata deleted or null, then changes have been made to data structs.
  //Either changed layout, or deleted all the fields. Need to always commit, because
  //CPTid clearing required.

  //Don't lock master row list, instead used Tid Local, even if it has more
  //lock acquisitions.

  TidLocal := GetTidLocal(Tid);
  case Phase of
    ccpData: TidLocal.Commit;
    ccpMetaIndex: begin
      TidLocal.IndexCommit(CTxt);
      inherited;
      FindRmRowProhibitLocks(Tid);
    end;
    ccpCleardown: begin
      Assert(Assigned(TidLocal.MyCache));
      (TidLocal.MyCache as TTidLocalCache).PutToCache(TidLocal)
    end;
  end;
end;

procedure TMemDBTablePersistent.Rollback(const TId: TTransactionId; Phase: TMemDBRollbackPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext);
var
  TidLocal: TTidLocal;
begin
  //Assume if metadata deleted or null, then changes have been made to data structs.
  //Either changed layout, or deleted all the fields. Need to always rollback, because
  //CPTid clearing required.

  //Don't lock master row list, instead used Tid Local, even if it has more
  //lock acquisitions.
  if Phase = rbpMetaRollback then
    inherited
  else
  begin
    TidLocal := GetOptTidLocal(Tid);
    if Assigned(TidLocal) then
    begin
      //Some very pathalogical cases involve rollback for nonexistent Tid.
      case Phase of
        rbpIndexRollback: TidLocal.IndexRollback(Ctxt);
        rbpDelayedRollback: begin
          TidLocal.Rollback;
          Assert(Assigned(TidLocal.MyCache));
          (TidLocal.MyCache as TTidLocalCache).PutToCache(TidLocal);
          //Not particularly harmful if we remove table mod locks late.
          FindRmRowProhibitLocks(Tid);
        end;
      end;
    end;
  end;
end;

function TMemDbTablePersistent.AnyChanges(const Tid:TTransactionId; Ctxt: TTXLocalContext): boolean;
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetTidLocal(Tid);
  result := FMetadata.AnyChanges(Tid, Ctxt) or TidLocal.DataChanged;
end;

function TMemDbTablePersistent.AnyChangesForTid(const Tid: TTransactionId; Ctxt: TTXLocalContext): boolean;
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetTidLocal(Tid);
  result := FMetadata.AnyChangesForTid(Tid, Ctxt) or TidLocal.DataChanged;
end;

function TMemDbTablePersistent.DataChangedForTid(const Tid:TTransactionId): boolean;
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetTidLocal(Tid);
  result := TidLocal.DataChanged;
end;

function TMemDbTablePersistent.LayoutChangesRequiredForTid(const Tid: TTransactionId): boolean;
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetTidLocal(Tid);
  result := TidLocal.LayoutChangeRequired;
end;

function TMemDBTablePersistent.GetOptTidLocal(const Tid: TTransactionId): TTidLocal;
begin
  FTidLocalLock.Acquire;
  try
    result := FTidLocalStructures.FLink.Owner as TTidLocal;
    while Assigned(result) do
    begin
      if result.FTid = Tid then
        break;
      result := result.FTidLocalLinks.FLink.Owner as TTidLocal;
    end;
  finally
    FTidLocalLock.Release;
  end;
end;

function TMemDbTablePersistent.GetTidLocal(const Tid: TTransactionId): TTidLocal;
begin
  result := GetOptTidLocal(Tid);
  if not Assigned(result) then
    raise EMemDBInternalException.Create(S_EXPECTED_TID_LOCAL);
end;


function TMemDBTablePersistent.GetMakeListHelpers(const Tid: TTransactionId;
                                                   var FieldHelper: TMemDblBufListHelper;
                                                   var IndexHelper: TMemDblBufListHelper): TTidLocal;
begin
  result := GetTidLocal(Tid);
  FieldHelper := result.FFieldHelper;
  IndexHelper := result.FIndexHelper;
end;


procedure TMemDBTablePersistent.GetCurrNxtMetaCopiesEx(const Tid: TTransactionId;
                                           var CC, NC: TMemTableMetadataItem;
                                           var CCFieldCount, CCIndexCount,
                                           NCFieldCount, NCINdexCount: integer;
                                           PinReason: TPinReason);
var
  Current, Next: TMemDBStreamable;
begin
  Assert(Assigned(GetTidLocal(Tid)));
  Current := FMetadata.PinCurrent(Tid, PinReason);
  Next := FMetadata.GetNext(Tid);
  CC := nil;
  NC := nil;
  CCFieldCount := 0;
  CCIndexCount := 0;
  NCFieldCount := 0;
  NCINdexCount := 0;
  if AssignedNotSentinel(Current) then
    CC := Current as TMemTableMetadataItem;
  if AssignedNotSentinel(Next) then
    NC := Next as TMemTableMetadataItem;
  if Assigned(CC) then
  begin
    CCFieldCount := CC.FieldDefs.Count;
    CCIndexCount := CC.IndexDefs.Count;
  end;
  if Assigned(NC) then
  begin
    NCFieldCount := NC.FieldDefs.Count;
    NCIndexCount := NC.IndexDefs.Count;
  end;
end;

procedure TMemDBTablePersistent.GetCurrNxtMetaCopies(const Tid: TTransactionId;
                                                     var CC, NC: TMemTableMetadataItem;
                                                     PinReason: TPinReason);
var
  CCFieldCount, NCFIeldCount, CCIndexCount, NCIndexCount: integer;
begin
  GetCurrNxtMetaCopiesEx(Tid, CC,NC, CCFieldCount, NCFieldCount, CCIndexCount, NCIndexCount, PinReason);
end;

procedure TMemDbTablePersistent.InvalidateCachedCur(const Tid: TTransactionId);
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetOptTidLocal(Tid);
  if Assigned(TidLocal) then
    TidLocal.InvalidateCachedCur;
end;

procedure TMemDbTablePersistent.InvalidateCachedNxtTid(const Tid: TTransactionId);
var
  TidLocal: TTidLocal;
begin
  TidLocal := GetOptTidLocal(Tid);
  if Assigned(TidLocal) then
    TidLocal.InvalidateCachedNxtTid;
end;

function TMemDbTablePersistent.FieldsByNames(const AB: TBufSelector; const Names: TMDBFieldNames; var AbsIdxs: TFieldOffsets; PinReason: TPinReason): TMemFieldDefs;
var
  MC: TMemDbStreamable;
  bufSel: TABSelType;
begin
  MC := nil;
  case AB.SelType of
    abCurrent: MC := Metadata.PinCurrent(AB.TId, PinReason);
    abNext: MC := Metadata.GetNext(AB.TId);
    abLatest: MC := Metadata.GetPinLatest(AB.TId, bufSel, PinReason);
  else
    Assert(false);
  end;
  if AssignedNotSentinel(MC) then
    result := FieldsByNamesInt(MC as TMemTableMetadataItem, Names, AbsIdxs)
  else
  begin
    SetLength(result, 0);
    SetLength(AbsIdxs, 0);
  end;
end;

function TMemDbTablePersistent.FieldByName(const AB: TBufSelector; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemFieldDef;
var
  MC: TMemDbStreamable;
  bufSel: TABSelType;
begin
  MC := nil;
  case AB.SelType of
    abCurrent: MC := Metadata.PinCurrent(AB.TId, PinReason);
    abNext: MC := Metadata.GetNext(AB.TId);
    abLatest: MC := Metadata.GetPinLatest(AB.TId, bufSel, PinReason);
  else
    Assert(false);
  end;
  if AssignedNotSentinel(MC) then
    result := FieldByNameInt(MC as TMemTableMetadataItem, Name, AbsIndex)
  else
    result := nil;
end;

function TMemDbTablePersistent.IndexByName(const AB: TBufSelector; const Name: string; var AbsIndex: integer; PinReason: TPinReason): TMemIndexDef;
var
  MC: TMemDbStreamable;
  bufSel: TABSelType;
begin
  MC := nil;
  case AB.SelType of
    abCurrent: MC := Metadata.PinCurrent(AB.TId, PinReason);
    abNext: MC := Metadata.GetNext(AB.TId);
    abLatest: MC := Metadata.GetPinLatest(AB.TId, bufSel, PinReason);
  else
    Assert(false);
  end;
  if AssignedNotSentinel(MC) then
    result := IndexByNameInt(MC as TMemTableMetadataItem, Name, AbsIndex)
  else
    result := nil;
end;

function TMemDbTablePersistent.GetUserTidLocalIndexRoot(TidLocal: TTidLocal; var Idx: TMemIndexDef; IdxName: string): TMemDBIndexGeneric;
begin
  result := TidLocal.GetUserIndexRoot(Idx, IdxName);
  if (Length(IdxName) = 0) and (TidLocal.Tid.Iso < ilSnapshot) then
  begin
    //Belt and braces in case caller tries to use internal index when shouldn't.
    Idx := nil;
    result := nil;
  end;
end;

{ TMemDBForeignKeyPersistent }

constructor TMemDBForeignKeyPersistent.Create;
begin
  inherited;
  FMetadata := TMemDBForeignKeyMetadata.Create;
end;

destructor TMemDBForeignKeyPersistent.Destroy;
begin
  FMetadata.Free;
  inherited;
end;

function TMemDBForeignKeyPersistent.AnyChanges(const Tid:TTransactionId; Ctxt: TTXLocalContext): boolean;
begin
  result := FMetadata.AnyChanges(Tid, Ctxt);
end;

function TMemDBForeignKeyPersistent.AnyChangesForTid(const Tid: TTransactionId; Ctxt: TTXLocalContext): boolean;
begin
  result := FMetadata.AnyChangesForTid(Tid, Ctxt);
end;

procedure TMemDBForeignKeyPersistent.ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
begin
  if FMetadata.AnyChangesForTid(Tid, Ctxt) then
  begin
    WrTag(Stream, mstFkStart);
    FMetadata.ToJournal(Tid, Stream, Compat, Ctxt);
    WrTag(Stream, mstFkEnd);
  end;
end;

procedure TMemDBForeignKeyPersistent.ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  CP: TMemDBStreamable;
begin
  CP := FMetadata.GetCurForToScratch(PseudoTid, Ctxt);
  if Assigned(CP) then
  begin
    WrTag(Stream, mstFkStart);
    FMetadata.ToScratch(PseudoTid, Stream, Compat, Ctxt);
    WrTag(Stream, mstFkEnd);
  end;
end;

procedure TMemDBForeignKeyPersistent.FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
begin
  //Premise is that this is being called given appropriate previous lookahead
  //and construction.
  ExpectTag(Stream, mstFkStart);
  FMetadata.FromJournal(PseudoTid, Stream, Ctxt, ReplayDets);
  ExpectTag(Stream, mstFkEnd);
end;

procedure TMemDBForeignKeyPersistent.FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  CP, NP: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
begin
  CP := FMetadata.GetCurUnderCommitLock;
  NP := FMetadata.GetNext(PseudoTid);
  ChangeFlagsFromPinned(CP, NP, Added, Changed, Deleted, Null);
  //Premise is that this is being called given appropriate previous lookahead
  //and construction.
  if not Null then
    raise EMemDBInternalException.Create(S_FROM_SCRATCH_REQUIRES_EMPTY_OBJ);
  ExpectTag(Stream, mstFkStart);
  FMetadata.FromScratch(PseudoTid, Stream, Opts, Ctxt, ReplayDets);
  ExpectTag(Stream, mstFkEnd);
end;

procedure TMemDBForeignKeyPersistent.SizeHint(const Tid: TTransactionId; var SizeHint: TDBSizeHint);
var
  CP, NP: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
begin
  CP := FMetadata.PinCurrent(Tid, pinFinalCheck);
  NP := FMetadata.GetNext(Tid);
  ChangeFlagsFromPinned(CP, NP, Added, Changed, Deleted, Null);

  if Added then
    SizeHint.FKAdd := true;
end;

procedure TMemDBForeignKeyPersistent.PreCommit(const Tid: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  CP, NP: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
  SelLatest, SelCurrent: TBufSelector;
  EntityReferring, EntityReferred: TMemDBEntity;
  CCEntityReferring, CCEntityReferred: TMemDbEntity;
  FKM, FKMCC: TMemForeignKeyMetadataItem;
  M: TMemDBTableMetadata;
  Meta: TMemDBFKMeta;
  CCMeta: TMemDBFKMeta;
  ff: integer;
  TidLocal: TTidLocal;

begin
  inherited; //Check Pre-commits metadata.
  if not (Phase = pcpFKeys) then
    raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);

  FMetadata.RequireCurrentAtomic(Tid); //No changes in our metadata since pinned.

  CP := FMetadata.PinCurrent(Tid, pinFinalCheck);
  NP := FMetadata.GetNext(Tid);
  ChangeFlagsFromPinned(CP, NP, Added, Changed, Deleted, Null);

  if Deleted or Null then
    exit;

  FillChar(Meta, sizeof(Meta), 0);
  //Very basic metadata checking.
  (Metadata as TMemDBForeignKeyMetadata).ConsistencyCheck(Tid);
  Meta.Ctxt := Ctxt;

  //FKM = Latest.
  if AssignedNotSentinel(NP) then
    FKM := NP as TMemForeignKeyMetadataItem
  else if AssignedNotSentinel(CP) then
    FKM := CP as TMemForeignKeyMetadataItem
  else
    FKM := nil;

  if NotAssignedOrsentinel(FKM) then
    raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);

  //Metadata latest selector.
  SelLatest := MakeLatestBufSelector(Tid);

  EntityReferring := nil;
  EntityReferred := nil;
  CCEntityReferring := nil;
  CCEntityReferred := nil;

  Meta.Tid := Tid;
  Meta.Opts := Opts;

  try
    //ReferringIndex.
    EntityReferring := ParentDB.EntitiesByName(SelLatest, FKM.TableReferer, pinFinalCheck, Ctxt, true);
    if not (Assigned(EntityReferring) and (EntityReferring is TMemDBTablePersistent)) then
      raise EMemDBException.Create(S_FK_TABLE_NOT_FOUND);
    Meta.TableReferring := EntityReferring as TMemDBTablePersistent;

    Meta.TableReferring.Metadata.RequireCurrentAtomic(Tid);

    M := Meta.TableReferring.Metadata as TMemDBTableMetadata;
    Meta.IndexDefReferring := Meta.TableReferring.IndexByName(SelLatest, FKM.IndexReferer, Meta.IndexDefReferringAbsIdx, pinFinalCheck);
    if not Assigned(Meta.IndexDefReferring) then
      raise EMemDBException.Create(S_FK_INDEX_NOT_FOUND);
    //..and fields (names should already have been checked, tables before fkeys).
    Meta.FieldDefsReferring := Meta.TableReferring.FieldsByNames(SelLatest, Meta.IndexDefReferring.FieldArray, Meta.FieldDefsReferringAbsIdx, pinFinalCheck);
    if Length(Meta.FieldDefsReferring) = 0 then
      raise EMemDBInternalException.Create(S_FK_INDEX_FIELD_INTERNAL);

    if (Length(Meta.FieldDefsReferring) <> Length(Meta.FieldDefsReferringAbsIdx)) then
      raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);

    //Setup Meta struct for index referring.
    TidLocal := Meta.TableReferring.GetTidLocal(Tid);
    if (Length(TidLocal.FIndexChangesets) <= Meta.IndexDefReferringAbsIdx)
      or (TidLocal.FIndexChangesets[Meta.IndexDefReferringAbsIdx] * [ictAdded, ictChangedFieldNumber] = []) then
    begin
      //Evolving index, not newly created.
      Meta.IndexReferring :=
        Meta.TableReferring.FMasterIndexes[Meta.IndexDefReferringAbsIdx] as TMemDBIndex;
      Assert(Assigned(Meta.IndexReferring));

      Meta.IndexReferringLatestSel := abNext; //Evolving current to next.

      //Should be using final offsets which agree with abx idxs.
      if not (FieldOffsetsSame(Meta.IndexReferring.FinalFieldOffsets,
          Meta.FieldDefsReferringAbsIdx)) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);

      //Even if row is temporarily marked as sparse for some later field
      //rearrangement for some later index, it should not affect this idx.
      if not (FieldOffsetsSame(Meta.IndexReferring.SparseFieldOffsets,
          Meta.FieldDefsReferringAbsIdx)) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);
    end
    else
    begin
      Assert(TidLocal.FNewBuildIndices.Count > Meta.IndexDefReferringAbsIdx);
      Meta.IndexReferring := TidLocal.FNewBuildIndices[Meta.IndexDefReferringAbsIdx] as TMemDBIndex;
      Assert(Assigned(Meta.IndexReferring));

      Meta.IndexReferringLatestSel := abCurrent; //Newly created.

      //Okaaaaay. If newly created, we might or might not be using the sparse offsets,
      //depending on whether index only added, or index added due to field
      //rearrangement.
      if TidLocal.LayoutChangeRequired then
      begin
        //Expect index to be using sparse offsets.
        if not (FieldOffsetsSame(Meta.IndexReferring.SparseFieldOffsets,
            Meta.FieldDefsReferringAbsIdx)) then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);
        //Don't check final offsets here, we're not worried about them.
      end
      else
      begin
        if not (FieldOffsetsSame(Meta.IndexReferring.FinalFieldOffsets,
            Meta.FieldDefsReferringAbsIdx)) then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);
      end;
    end;

    //Referred index.
    EntityReferred := ParentDB.EntitiesByName(SelLatest, FKM.TableReferred, pinFinalCheck, Ctxt, true);
    if not (Assigned(EntityReferred) and (EntityReferred is TMemDBTablePersistent)) then
      raise EMemDBException.Create(S_FK_TABLE_NOT_FOUND);
    Meta.TableReferred := EntityReferred as TMemDBTablePersistent;

    Meta.TableReferred.Metadata.RequireCurrentAtomic(Tid);

    M := Meta.TableReferred.Metadata as TMemDBTableMetadata;
    Meta.IndexDefReferred := Meta.TableReferred.IndexByName(SelLatest, FKM.IndexReferred, Meta.IndexDefReferredAbsIdx, pinFinalCheck);
    if not Assigned(Meta.IndexDefReferred) then
      raise EMemDBException.Create(S_FK_INDEX_NOT_FOUND);
    //...And fields (names should already have been checked, tables before fkeys).
    Meta.FieldDefsReferred := Meta.TableReferred.FieldsByNames(SelLatest, Meta.IndexDefReferred.FieldArray, Meta.FieldDefsReferredAbsIdx, pinFinalCheck);
    if Length(Meta.FieldDefsReferred) = 0 then
      raise EMemDBInternalException.Create(S_FK_INDEX_FIELD_INTERNAL);

    if (Length(Meta.FieldDefsReferred) <> Length(Meta.FieldDefsReferredAbsIdx)) then
      raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);


    //Setup Meta struct for index referred.
    TidLocal := Meta.TableReferred.GetTidLocal(Tid);
    if (Length(TidLocal.FIndexChangesets) <= Meta.IndexDefReferredAbsIdx)
      or (TidLocal.FIndexChangesets[Meta.IndexDefReferredAbsIdx] * [ictAdded, ictChangedFieldNumber] = []) then
    begin
      //Evolving index, not newly created.
      Meta.IndexReferred :=
        Meta.TableReferred.FMasterIndexes[Meta.IndexDefReferredAbsIdx] as TMemDBIndex;
      Assert(Assigned(Meta.IndexReferred));

      Meta.IndexReferredLatestSel := abNext; //Evolving current to next.

      //Should be using final offsets which agree with abx idxs.
      if not (FieldOffsetsSame(Meta.IndexReferred.FinalFieldOffsets,
          Meta.FieldDefsReferredAbsIdx)) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);

      //Even if row is temporarily marked as sparse for some later field
      //rearrangement for some later index, it should not affect this idx.
      if not (FieldOffsetsSame(Meta.IndexReferred.SparseFieldOffsets,
          Meta.FieldDefsReferredAbsIdx)) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);
    end
    else
    begin
      Assert(TidLocal.FNewBuildIndices.Count > Meta.IndexDefReferredAbsIdx);
      Meta.IndexReferred := TidLocal.FNewBuildIndices[Meta.IndexDefReferredAbsIdx] as TMemDBIndex;
      Assert(Assigned(Meta.IndexReferred));

      Meta.IndexReferredLatestSel := abCurrent; //Newly created.

      //Okaaaaay. If newly created, we might or might not be using the sparse offsets,
      //depending on whether index only added, or index added due to field
      //rearrangement.
      if TidLocal.LayoutChangeRequired then
      begin
        //Expect index to be using sparse offsets.
        if not (FieldOffsetsSame(Meta.IndexReferred.SparseFieldOffsets,
            Meta.FieldDefsReferredAbsIdx)) then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);
        //Don't check final offsets here, we're not worried about them.
      end
      else
      begin
        if not (FieldOffsetsSame(Meta.IndexReferred.FinalFieldOffsets,
            Meta.FieldDefsReferredAbsIdx)) then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);
      end;
    end;

    //Index uniqueness
    if not (iaUnique in Meta.IndexDefReferred.IndexAttrs) then
      raise EMemDBException.Create(S_INDEX_FOR_FK_UNIQUE_ATTR);

    //Not nullness - required for failing partial
    //matches later on.
    if not (iaNotNull in Meta.IndexDefReferred.IndexAttrs) then
      raise EMemDBException.Create(S_INDEX_REFERRED_FOR_FK_NOT_NULL_ATTR);

    //Indexes have same field count and type / order.
    if Length(Meta.FieldDefsReferring) <> Length(Meta.FieldDefsReferred) then
      raise EMemDbException.Create(S_FK_INDEXES_DIFF_FIELDCOUNT);

    for ff := 0 to Pred(Length(Meta.FieldDefsReferring)) do
    begin
      //Field type cross check.
      if Meta.FieldDefsReferring[ff].FieldType <> Meta.FieldDefsReferred[ff].FieldType then
        raise EMemDBException.Create(S_FK_FIELDS_DIFFERENT_TYPES);
    end;

    //Record strictness here so we don't have to go trawling thru
    //CC/NC meta to find it again.
    Meta.StrictMatch := FKM.StrictMatch;

    if not Added then
    begin
      //Whether changed or not, should be able to get hold of CCopy of index
      //and field defs, and check that they are the "same" (AbsIdx)
      //as the latest ones. Explicit check tables, indexes and fields have not
      //been moved around (too much) under our feet.

      //This a slightly more obvious and sensible check of potential multiple
      //index, field, table renames (which may have been renamed more than once).
      //These conditions were implicit, but not explicitly checked for previously.

      FillChar(CCMeta, sizeof(CCMeta), 0);
      FKMCC := CP as TMemForeignKeyMetadataItem;
      if NotAssignedOrSentinel(FKMCC) then
        raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_1);

      //If strictness criteria change, then we need to rebuild
      //the lists from scratch.
      Meta.Reindex := FKMCC.StrictMatch <> FKM.StrictMatch;

      //If we have a current copy (not added), then it must have referred to
      //existing table objects, and those existing table objects must have
      //been present in same copy as CC of our metadata.

      //Tables.
      SelCurrent := MakeCurrentBufSelector(Tid);
      CCEntityReferring := ParentDB.EntitiesByName(SelCurrent, FKMCC.TableReferer, pinFinalCheck, Ctxt, true);
      CCEntityReferred := ParentDB.EntitiesByName(SelCurrent, FKMCC.TableReferred, pinFinalCheck, Ctxt, true);

      //Tables actually have to be the same object in memory.
      if (EntityReferring <> CCEntityReferring)
        or (EntityReferred <> CCEntityReferred) then
        raise EMemDBInternalException.Create(S_FOREIGN_KEY_UNDERLYING_TABLE_CHANGED);
      CCMeta.TableReferring := CCEntityReferring as TMemDBTablePersistent;
      CCMeta.TableReferred := CCEntityReferred as TMemDbTablePersistent;

      //Indexes.
      M := CCMeta.TableReferring.Metadata as TMemDBTableMetadata;
      CCMeta.IndexDefReferring := CCMeta.TableReferring.IndexByName(SelCurrent, FKMCC.IndexReferer, CCMeta.IndexDefReferringAbsIdx, pinFinalCheck);
      M := CCMeta.TableReferred.Metadata as TMemDBTableMetadata;
      CCMeta.IndexDefReferred := CCMeta.TableReferred.IndexByName(SelCurrent, FKMCC.IndexReferred, CCMeta.IndexDefReferredAbsIdx, pinFinalCheck);
      //Index objs do not actually need to be the same object (copied on write),
      //and nor do they have to have the same name, or refer to the same fields,
      //but for them to be the "same" index, we expect the IndexIndex (which is AbsIndex, not NDIndex),
      //to be the same (hence why we have changeset arrays).
      if (CCMeta.IndexDefReferringAbsIdx <> Meta.IndexDefReferringAbsIdx)
        or (CCMeta.IndexDefReferredAbsIdx <> Meta.IndexDefReferredAbsIdx) then
        raise EMemDBInternalException.Create(S_FOREIGN_KEY_UNDERLYING_INDEX_CHANGED);

      //Fields.
      M := CCMeta.TableReferring.Metadata as TMemDBTableMetadata;
      CCMeta.FieldDefsReferring := CCMeta.TableReferring.FieldsByNames(SelCurrent, CCMeta.IndexDefReferring.FieldArray, CCMeta.FieldDefsReferringAbsIdx, pinFinalCheck);
      M := CCMeta.TableReferred.Metadata as TMemDBTableMetadata;
      CCMeta.FieldDefsReferred := CCMeta.TableReferred.FieldsByNames(SelCurrent, CCMeta.IndexDefReferred.FieldArray, CCMeta.FieldDefsReferredAbsIdx, pinFinalCheck);

      //Expect CC meta to be as consistent as NCMeta....
      if Length(CCMeta.FieldDefsReferring) <> Length(CCMeta.FieldDefsReferred) then
        raise EMemDBInternalException.Create(S_FOREIGN_KEY_UNDERLYING_FIELD_CHANGED);

      //And lengths between them also to be the same.
      if Length(CCMeta.FieldDefsReferring) <> Length(Meta.FieldDefsReferred) then
        raise EMemDBInternalException.Create(S_FOREIGN_KEY_UNDERLYING_FIELD_CHANGED);

      //And expect field defs to have same absIdx as before, even if field rearrangement.
      for ff := 0 to Pred(Length(CCMeta.FieldDefsReferring)) do
      begin
        //As with Index defs, field defs do not need to be the same object, but they need
        //to be (for each xaction changeset) at the same AbsIdx as previously,
        //hence changeset arrays.
        if (CCMeta.FieldDefsReferringAbsIdx[ff] <> Meta.FieldDefsReferringAbsIdx[ff])
          or (CCMeta.FieldDefsReferredAbsIdx[ff] <> Meta.FieldDefsReferredAbsIdx[ff]) then
          raise EMemDBInternalException.Create(S_FOREIGN_KEY_UNDERLYING_FIELD_CHANGED);
      end;
    end;

    //And now the grunt work of checking the relation.
    CreateCheckForeignKeyRowSets(Tid, Meta);
  finally
    if Assigned(EntityReferring) then
      EntityReferring.FProxy.Release;
    if Assigned(EntityReferred) then
      EntityReferred.FProxy.Release;
    if Assigned(CCEntityReferring) then
      CCEntityReferring.FProxy.Release;
    if Assigned(CCEntityReferred) then
      CCEntityReferred.FProxy.Release;
  end;
end;


procedure TMemDBForeignKeyPersistent.CreateReferringAddedList(const Meta: TMemDBFKMeta);
var
  MasterRows: boolean;
  CC, NC: TMemDBStreamable;
  CF, NF: TMemRowFields;
  Added, Changed, Deleted, Null: boolean;
  TidLocal: TTidLocal;
  IRec, IRecAdd: TItemRec;
  Row: TMemDBRow;
  AddToList: boolean;
  IRet: TIsRetVal;
  DCPHeldRow: TMemDBRow;
  CheckOffsets: TFieldOffsets;
begin
  //We know meta is up to date.
  CC := FMetadata.PinCurrent(Meta.Tid, pinFinalCheck);
  NC := FMetadata.GetNext(Meta.Tid);
  FMetadata.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);
  DCPHeldRow := nil;

  MasterRows := Added or Meta.Reindex;
  TidLocal := Meta.TableReferring.GetTidLocal(Meta.Tid);
  try
    //Cursor init.
    if MasterRows then
    begin
      if OptApplies(optGuaranteedSerial, Meta.Opts) then
        IRec := Meta.TableReferring.FMasterRowList.GetAnItem
      else
      begin
        Meta.TableReferring.FMasterRowLock.Acquire;
        try
          //But only master row lock protects against concurrent insertion into
          //the structure (separate user operations)
          IRec := Meta.TableReferring.FMasterRowList.GetAnItem;
          if Assigned(IRec) then
            Row := IRec.Item as TMemDBRow
          else
            Row := nil;
          while Assigned(IRec) and not Row.DCPHold do
          begin
            Meta.TableReferring.FMasterRowList.GetAnotherItem(IRec);
            if Assigned(IRec) then
              Row := IRec.Item as TMemDBRow
            else
              Row := nil;
          end;
          DCPHeldRow := Row;
        finally
          Meta.TableReferring.FMasterRowLock.Release;
        end;
      end;
    end
    else if not TidLocal.LayoutChangeRequired then //Layout change -> No rows added.
        IRec := TidLocal.FCPRows.GetAnItem
    else
      IRec := nil; //Skip if layout change.

    //Loop body.
    while Assigned(IRec) do
    begin
      Row := IRec.Item as TMemDBRow;
      if MasterRows or Row.AnyChangesForTid(Meta.Tid, Meta.Ctxt) then
      begin
        CC := Row.GetCurUnderCommitLock;
        NC := Row.GetNext(Meta.Tid);

        Row.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);
        if not (Deleted or Null) then
        begin
          if Changed then
          begin
            //Row changed.
            AddToList := MasterRows;
            if not AddToList then
            begin
              //Row changed, not master rebuild.

              //We're pinning here not from an index, but "raw".
              //Need up to date fields. Can be out of date and not caught
              //by row local pre-commit if iso < repeatable read.

              CF := CC as TMemRowFields;
              NF := NC as TMemRowFields;
              //Not master rows.
              //For IRec to be assigned -> not TidLocal.LayoutChangeRequired
              //just above in the loop iterator.
              if CF.Sparse or NF.Sparse then
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);

              //Add to list if there's actually some sensible change.
              CheckOffsets := Meta.IndexReferring.FinalFieldOffsets;
              AddToList := not SameLayoutFieldsSame(CF, NF, CheckOffsets);
            end
            else
            begin
              //Row changed, and master rebuild.

              //Previously here always added everything (master rows), however
              //still need to discard based on matching strictness.
              NF := NC as TMemRowFields;
              if NotAssignedOrSentinel(NF) then
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);

              if NF.Sparse then
                CheckOffsets := Meta.IndexReferring.SparseFieldOffsets
              else
                CheckOffsets := Meta.IndexReferring.FinalFieldOffsets;
            end;
          end
          else
          begin
            //Row not changed, row added, and possibly master rebuild.

            //Must be row added, or MasterRows (meta added, add all rows, or
            //index strictness changed).
            if not (Added or MasterRows) then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);
            AddToList := true;

            if Added then
            begin
              if NotAssignedOrSentinel(NC) then
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);
              NF := NC as TMemRowFields
            end
            else //Not changed, deleted or Null.
            begin
              if NotAssignedOrSentinel(CC) then
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);
              NF := CC as TMemRowFields;
            end;

            if NF.Sparse then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);

            CheckOffsets := Meta.IndexReferring.FinalFieldOffsets;
          end;
          //Now final partly/fully NULL checking vs strict matches.
          if AddToList then
          begin
            if not FieldOffsetsSame(CheckOffsets, Meta.FieldDefsReferringAbsIdx) then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);

            if not Meta.StrictMatch then
              AddToList := not AnyFieldsNull(NF, CheckOffsets)
            else
              AddToList := not AllFieldsNull(NF, CheckOffsets);
          end;
          if AddToList then
          begin
            IRet := Meta.Lists.FReferringAdded.AddItem(Row, IRecAdd);
            if (IRet <> rvOK) then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_2);
          end;
        end;
      end;
      //Cursor Incr.
      if MasterRows then
      begin
        if OptApplies(optGuaranteedSerial, Meta.Opts) then
          Meta.TableReferring.FMasterRowList.GetAnotherItem(IRec)
        else
        begin
          Meta.TableReferring.FMasterRowLock.Acquire;
          try
            Assert(IRec.Item = Row);
            Assert(Row = DCPHeldRow);
            Meta.TableReferring.FMasterRowList.GetAnotherItem(IRec);
            if Assigned(IRec) then
              Row := IRec.Item as TMemDBRow
            else
              Row := nil;
            while Assigned(IRec) and not Row.DCPHold do
            begin
              Meta.TableReferring.FMasterRowList.GetAnotherItem(IRec);
              if Assigned(IRec) then
                Row := IRec.Item as TMemDBRow
              else
                Row := nil;
            end;
            DCPHeldRow.DCPRelease;
            DCPHeldRow := Row;
          finally
            Meta.TableReferring.FMasterRowLock.Release;
          end;
        end;
      end
      else
        TidLocal.FCPRows.GetAnotherItem(IRec);
    end;
  finally
    DCPHeldRow.DCPRelease;
  end;
end;


// N.B This trim is sorta optional:
// We create list of added rows, and trim those that were already there.
// This is the case because the index on the referring does not need to be unique,
// so added is "not really" if it was already there.

// For those which were already there, we know the FK relationships holds,
// and that value would be re-checked if deleted from referred table.
//
// Add after previous ambiguity.
// If we did not do this trim, it wouldn't affect the results of the FK check.
procedure TMemDBForeignKeyPersistent.TrimReferringAddedList(const Meta: TMemDBFKMeta);
var
  LookasideRV: TISRetVal;
  LookasideIRec, NextLookasideIRec: TItemRec;
  LookupRow: TMemDbRow;
  LookupFields: TMemRowFields;
  LookupFieldRecs: TMemDbFieldDataRecs;
  SearchVal: TMemDbIndexSearchVal;
  INode: TMemDBIndexLeaf;
{$IFOPT C+}
  DataFields: TMemRowFields;
{$ENDIF}
  CC, NC: TMemDBStreamable;
  CF, NF: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
  TidLocal: TTidLocal;
begin
  CC := FMetadata.PinCurrent(Meta.Tid, pinFinalCheck);
  NC := FMetadata.GetNext(Meta.Tid);
  FMetadata.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);

  if not (Added or Meta.Reindex) then //No trim if relation newly added, all rows considered.
  begin
    //If layout change, then no trimming to do, either list is empty,
    //(no data changed), or list contains all rows (newly added).
    TidLocal := Meta.TableReferring.GetTidLocal(Meta.Tid);

    if not TidLocal.LayoutChangeRequired then
    begin
      //We can trim from the list all those items that can be found
      //in the *current* index of the table.

      //Cannot encounter newly added index here:
      //If index newly added this commit then either
      //a) FK must be newly added, should not get here.
      //b) LayoutChange has caused newly added index, in which case, no trim.
      if Meta.IndexReferringLatestSel <> abNext then
        raise EMemDBInternalException.Create(S_FK_INTERNAL_INDEX_SEL);

      SearchVal := TMemDbIndexSearchVal.Create;
      try
        //No fancy calculation of index tag required
        //Don't need to worry about ChangedFieldNumber or Added, because
        //LatestSel checks index has been around for at least one commit.

        //Hoist meta check out of loop.
        if not FieldOffsetsSame(Meta.FieldDefsReferringAbsIdx,
               Meta.IndexReferring.FinalFieldOffsets) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_3);

        LookasideIRec := Meta.Lists.FReferringAdded.GetAnItem;
        while Assigned(LookasideIRec) do
        begin
          LookupRow := LookasideIRec.Item as TMemDbRow;
          //Effectively GetPinLatest, but we can skip atomicity checks and
          //look directly.
          CF := LookupRow.GetCurUnderCommitLock;
          NF := LookupRow.GetNext(Meta.Tid);
          if Assigned(NF) then
          begin
            Assert(not (NF is TMemDeleteSentinel));
            LookupFields := NF as TMemRowFields;
          end
          else
          begin
            Assert(not (CF is TMemDeleteSentinel));
            LookupFields := CF as TMemRowFields;
          end;

          //As we assume that Index has current and latest, we also assume
          //fields are not sparse, because no layout change required.
          if LookupFields.Sparse then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_3);

          LookupFieldRecs := BuildMultiDataRecs(LookupFields,
            Meta.IndexReferring.FinalFieldOffsets);
          SearchVal.FFieldSearchVals := LookupFieldRecs;

          //Now find in current version of index.
          INode := Meta.IndexReferring.Find(abCurrent, SearchVal);
          if Assigned(INode) then
          begin
{$IFOPT C+}
            //Let's just check.
            Assert(Assigned(INode.Pin));
            Assert(TObject(INode.Pin) is PMemDBIndexPin);
            DataFields := PMemDBIndexPin(INode.Pin).PinnedItem as TMemRowFields;
            if DataFields.Sparse then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_3);
            if not SameLayoutFieldsSame(LookupFields, DataFields,
              Meta.IndexReferring.FinalFieldOffsets) then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_3);
{$ENDIF}
          end;
          NextLookasideIRec := LookasideIRec;
          LookasideRV := Meta.Lists.FReferringAdded.GetAnotherItem(NextLookasideIRec);
          if not (LookasideRV in [rvOK, rvNotFound]) then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_3);
          if Assigned(INode) then
          begin
            LookasideRV := Meta.Lists.FReferringAdded.RemoveItem(LookasideIRec);
            if LookasideRV <> rvOK then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_3);
          end;
          LookasideIRec := NextLookasideIRec;
        end;
      finally
        SearchVal.Release;
      end;
    end;
  end;
end;


procedure TMemDBForeignKeyPersistent.CreateReferredDeletedList(const Meta: TMemDBFKMeta);
var
  CC, NC: TMemDbStreamable;
  Added, Changed, Deleted, Null: boolean;
  TidLocal: TTidLocal;
  IRec, IRecAdd: TItemRec;
  RV: TIsRetVal;
  Row: TMemDBRow;
  AddToList: boolean;
  CurFields, NxtFields: TMemRowFields;
begin
  CC := FMetadata.PinCurrent(Meta.Tid, pinFinalCheck);
  NC := FMetadata.GetNext(Meta.Tid);
  FMetadata.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);
  if not (Added or Meta.Reindex) then
  begin
    TidLocal := Meta.TableReferred.GetTidLocal(Meta.Tid);
    if not TidLocal.LayoutChangeRequired then
    begin
      //Hoist meta check out of loop.
      if not FieldOffsetsSame(Meta.IndexReferred.FinalFieldOffsets,
        Meta.FieldDefsReferredAbsIdx) then
        raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_4);

      IRec := TidLocal.FCPRows.GetAnItem;
      while Assigned(IRec) do
      begin
        Row := IRec.Item as TMemDBRow;
        if Row.AnyChangesForTid(Meta.Tid, Meta.Ctxt) then
        begin
          CC := Row.GetCurUnderCommitLock;
          NC := Row.GetNext(Meta.Tid);

          Row.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);
          if not Added then
          begin
            if Deleted then
              AddToList := true
            else if Changed then
            begin
              CurFields := CC as TMemRowFields;
              NxtFields := NC as TMemRowFields;
              //Deleted rows / value sets cannot be sparse, previous changes
              //must have been committed.
              if CurFields.Sparse or NxtFields.Sparse then
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_4);

              AddToList := not SameLayoutFieldsSame(CurFields, NxtFields,
                Meta.IndexReferred.FinalFieldOffsets);
            end
            else //Should always be added, deleted or changed.
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_4);

            if AddToList then
            begin
              RV := Meta.Lists.FReferredDeleted.AddItem(Row, IRecAdd);
              if RV <> rvOK then
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_4);
            end;
          end;
        end;
        TidLocal.FCPRows.GetAnotherItem(IRec);
      end;
    end;
  end;
end;


// N.B. This trim is not quite so optional.
//
// We make a note of all rows deleted, but then trim those, where another
// row with the same value has simultaneously been re-added into the table.
// In this case, the index is unique, so deleted is "not really"
// if re-added somewhere else.
//
// If we removed this trim, then a simultaneous delete-readd would fail the FK
// relationship, where arguably, it shouldn't.
// Issue of semantics as to whether you allow a delete,re-add on rows which
// are depended on by another table.
procedure TMemDBForeignKeyPersistent.TrimReferredDeletedList(const Meta: TMemDBFKMeta);
var
  SearchVal: TMemDBRowLookasideSearchVal;
{$IFOPT C+}
  AddRow: TMemDBRow;
  AddRowFields: TMemRowFields;
{$ENDIF}
  CC, NC: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
  TidLocal: TTidLocal;
  IRec, IRecAdd: TItemRec;
  Row: TMemDBRow;
  AddToList: boolean;
  CurFields, NextFields: TMemRowFields;
  RV, AddedRV, DeletedRV: TIsRetVal;
  DeletedIRec, NextDeletedIRec, AddedIRec: TItemRec;
  DelRow: TMemDBRow;
  DelRowFields: TMemRowFields;
  DelFields: TMemDBFieldDataRecs;
  DelDel: boolean;

begin
  CC := FMetadata.PinCurrent(Meta.Tid, pinFinalCheck);
  NC := FMetadata.GetNext(Meta.Tid);
  FMetadata.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);

  if not (Added or Meta.Reindex) then //If newly added, referred deleted list empty.
  begin
    TidLocal := Meta.TableReferred.GetTidLocal(Meta.Tid);

    if not TidLocal.LayoutChangeRequired then //If layout change required, referred deleted list empty.
    begin
      SearchVal := TMemDBRowLookasideSearchVal.Create;
      try
        //Hoist meta check out of loop, we'll need this index in a bit.
        if not FieldOffsetsSame(Meta.FieldDefsReferredAbsIdx,
               Meta.IndexReferred.FinalFieldOffsets) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);

        IRec := TidLocal.FCPRows.GetAnItem;
        //Created referred added list.
        while Assigned(IRec) do
        begin
          Row := IRec.Item as TMemDBRow;
          if Row.AnyChangesForTid(Meta.Tid, Meta.Ctxt) then
          begin
            CC :=  Row.GetCurUnderCommitLock;
            NC := Row.GetNext(Meta.Tid);

            Row.ChangeFlagsFromPinned(CC, NC, Added, Changed, Deleted, Null);
            if not Deleted then
            begin
              if Added or Changed then
              begin
                AddToList := Added;
                if not AddToList then
                begin
                  CurFields := CC as TMemRowFields;
                  NextFields := NC as TMemRowFields;

                  if CurFields.Sparse or NextFields.Sparse then
                    raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);

                  AddToList := not SameLayoutFieldsSame(CurFields, NextFields,
                    Meta.FieldDefsReferredAbsIdx);
                end;
              end
              else //Do not expect unchanged rows here.
              begin
                raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);
                AddToList := false; //Placate compiler.
              end;
              //OK, add to lookaside.
              if AddToList then
              begin
                RV := Meta.Lists.FReferredAdded.AddItem(Row, IRecAdd);
                if not (RV in [rvOK, rvDuplicateKey]) then
                  raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);
              end;
            end;
          end;
          TidLocal.FCPRows.GetAnotherItem(IRec);
        end;

        //Now do a bit of differencing.

        //For each set of "previous" fields in the deleted list,
        //we can trim the row if they are in the "next" fields in the added list.
        DeletedIRec := Meta.Lists.FReferredDeleted.GetAnItem;
        while Assigned(DeletedIRec) do
        begin
          DelRow := DeletedIRec.Item as TMemDBRow;

          CC := DelRow.GetCurUnderCommitLock;
          //Row already in lookaside, concurrency checks done.
          //Row is deleted row, so no further type checking needed.
          DelRowFields := CC as TMemRowFields;
          DelFields := BuildMultiDataRecs(DelRowFields, Meta.FieldDefsReferredAbsIdx);

          SearchVal.FieldSearchVals := DelFields;

          AddedRV := Meta.Lists.FReferredAdded.FindByIndex(
            @Meta, SearchVal, AddedIRec);
          if not (AddedRV in [rvOK, rvNotFound]) then
            raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);
          //DelDel => Entry in referred deleted also in referred added.
          DelDel := AddedRV = rvOK;

          //Next IRec round the loop.
          NextDeletedIRec := DeletedIRec;
          DeletedRV := Meta.Lists.FReferredDeleted.GetAnotherItem(NextDeletedIRec);
          if not (DeletedRV in [rvOK, rvNotFound]) then
            raise EMemDbInternalException.Create(S_FKEYS_INTERNAL_5);

          if DelDel then
          begin
{$IFOPT C+}
            //AddRow is the referred added item we seached for to determine
            //deleted row is not really deleted.
            AddRow := AddedIRec.Item as TMemDBRow;
            //Debug check that row we're not really deleting is indeed same as
            //newly added row.
            // Deleted row fields in DelRowFields.
            AddRowFields := AddRow.GetNext(Meta.Tid) as TMemRowFields;

            //No fields sparse: if layout change no lists here to trim.
            if AddRowFields.Sparse or DelRowFields.Sparse then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);

            Assert(SameLayoutFieldsSame(AddRowFields,
              DelRowFields, Meta.FieldDefsReferredAbsIdx));
{$ENDIF}
            DeletedRV := Meta.Lists.FReferredDeleted.RemoveItem(DeletedIRec);
            if DeletedRV <> rvOK then
              raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_5);
          end;
          DeletedIRec := NextDeletedIRec;
        end;
      finally
        SearchVal.Free;
      end;
    end;
  end;
end;


procedure TMemDBForeignKeyPersistent.CheckOutstandingCrossRefs(const Meta: TMemDBFKMeta);
var
  SearchVal: TMemDBIndexSearchVal;
  ListIRec: TItemRec;
  ListRow: TMemDbRow;
  ListRowFields: TMemRowFields;
  ListDataRecs: TMemDbFieldDataRecs;
  Offsets: TFieldOffsets;
  LeafRet: TMemDbIndexLeaf;
{$IFOPT C+}
  SearchRow: TMemDBRow;
  SearchRowFields: TMemRowFields;
  SearchOffsets: TFieldOffsets;
{$ENDIF}
  CF, NF: TMemDbStreamable;
begin
  //OK, so we now need to check:
  //1. That for every item in Referrer added, there is an entry in referred table.
  //2. That for every entry in Referred deleted, there is no entry in referrer table.

  //Check referring added values in referred.
  SearchVal := TMemDBIndexSearchVal.Create;
  try
    ListIRec := Meta.Lists.FReferringAdded.GetAnItem;
    while Assigned(ListIRec) do
    begin
      ListRow := ListIRec.Item as TMemDbRow;
      CF := ListRow.GetCurUnderCommitLock;
      NF := ListRow.GetNext(Meta.Tid);
      if Assigned(NF) then
      begin
        Assert(not (NF is TMemDeleteSentinel));
        ListRowFields := NF as TMemRowFields;
      end
      else
      begin
        Assert(not (CF is TMemDeleteSentinel));
        ListRowFields := CF as TMemRowFields;
      end;

      //However, fields can be sparse in added list.
      if ListRowFields.Sparse then
        Offsets := Meta.IndexReferring.SparseFieldOffsets
      else
        Offsets := Meta.IndexReferring.FinalFieldOffsets;

      if not FieldOffsetsSame(Offsets, Meta.FieldDefsReferringAbsIdx) then
        raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_6);

      //Referring added, new values in abLatest, cos can add from scratch too.
      ListDataRecs := BuildMultiDataRecs(ListRowFields,
        Meta.FieldDefsReferringAbsIdx);

      SearchVal.FFieldSearchVals := ListDataRecs;

      //Now look in referred table latest index for something in referrer.
      LeafRet := Meta.IndexReferred.Find(Meta.IndexReferredLatestSel, SearchVal);
      if not Assigned(LeafRet) then
        raise EMemDBConsistencyException.Create(S_FK_NOT_IN_REFERRED_TABLE);

{$IFOPT C+}
      //OK, check fields match.
      SearchRow := LeafRet.Row as TMemDBRow;
      CF := SearchRow.GetCurUnderCommitLock;
      NF := SearchRow.GetNext(Meta.Tid);
      if Assigned(NF) then
      begin
        Assert(not (NF is TMemDeleteSentinel));
        SearchRowFields := NF as TMemRowFields;
      end
      else
      begin
        Assert(not (CF is TMemDeleteSentinel));
        SearchRowFields := CF as TMemRowFields;
      end;

      //General offsets, can be sparse.
      if SearchRowFields.Sparse then
        SearchOffsets := Meta.IndexReferred.SparseFieldOffsets
      else
        SearchOffsets := Meta.IndexReferred.FinalFieldOffsets;

      if not FieldOffsetsSame(SearchOffsets, Meta.FieldDefsReferredAbsIdx) then
        raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_6);

      if not (DiffLayoutFieldsSame(ListRowFields, Offsets,
                                   SearchRowFields, SearchOffsets)) then
        raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_6);
{$ENDIF}
      Meta.Lists.FReferringAdded.GetAnotherItem(ListIRec);
    end;

    //Check deleted values in referred not in referring.

    ListIRec := Meta.Lists.FReferredDeleted.GetAnItem;
    while Assigned(ListIRec) do
    begin
      ListRow := ListIrec.Item as TMemDBRow;
      //Referred deleted, old values in abCurrent.
      ListRowFields := ListRow.GetCurUnderCommitLock as TMemRowFields;

      //Referred deleted not sparse.
      if ListRowFields.Sparse then
        raise EMemDbInternalException.Create(S_FKEYS_INTERNAL_6);

      Offsets := Meta.IndexReferred.FinalFieldOffsets;
      if not FieldOffsetsSame(Offsets, Meta.FieldDefsReferredAbsIdx) then
        raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_6);

      ListDataRecs := BuildMultiDataRecs(ListRowFields, Meta.IndexReferred.FinalFieldOffsets);

      SearchVal.FFieldSearchVals := ListDataRecs;

      //Now look in referring table latest index for something in referred.
      LeafRet := Meta.IndexReferring.Find(Meta.IndexReferringLatestSel, SearchVal);
      if Assigned(LeafRet) then
      begin
{$IFOPT C+}
        //Just check the fields really match.
        SearchRow := LeafRet.Row as TMemDBRow;
        CF := SearchRow.GetCurUnderCommitLock;
        NF := SearchRow.GetNext(Meta.Tid);
        if Assigned(NF) then
        begin
          Assert(not (NF is TMemDeleteSentinel));
          SearchRowFields := NF as TMemRowFields;
        end
        else
        begin
          Assert(not (CF is TMemDeleteSentinel));
          SearchRowFields := CF as TMemRowFields;
        end;

        //General offsets, can be sparse.
        if SearchRowFields.Sparse then
          SearchOffsets := Meta.IndexReferring.SparseFieldOffsets
        else
          SearchOffsets := Meta.IndexReferring.FinalFieldOffsets;

        if not FieldOffsetsSame(SearchOffsets, Meta.FieldDefsReferringAbsIdx) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_6);

        if not DiffLayoutFieldsSame(ListRowFields, Offsets,
                                    SearchRowFields, SearchOffsets) then
          raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_6);
{$ENDIF}
        raise EMemDBConsistencyException.Create(S_FK_IN_REFERRING_TABLE);
      end;

      Meta.Lists.FReferredDeleted.GetAnotherItem(ListIRec);
    end;
  finally
    SearchVal.Release;
  end;
end;


  //Referential integrity is violated when:
  //1. Rows / data are added to the Referring that do not exist in the referred.
  //2. Rows / data are deleted from the Referred that exist in the referring.

  //Initial list creation:

  //a) Change case:

  //a1)Referring Added:
  //Added / changed rows when new field data exists.
  //Can remove from added list if data previously in table, and unchanged, (not deleted)
  //Cannot remove from added list if another row with the data has been deleted.

  //a2)Referred deleted:
  //Changed / deleted rows: Original data changed or deleted.
  //If we have change-deleted in one place, then uniqueness constraints mean
  //the data is not to be found anywhere else in the table,
  //except where changed-added (no need to search unchanged rows).

  //b) From scratch case
  //Referring added list is all nondeleted rows, latest buffer.
  //Referrer deleted list is empty.

  //c) Handling the case where field indexes are changing.
  //i) Change case: No items in added or deleted for either table.
  //ii) From scratch case: Fine, just use new copy of fields.
  //iii) Table lookups by index, get the right index tag for the most recent table copy.

  //Final checking:

  //For each item left in referring added list, there should be a row in the referrer table.
  //For each item left in the referred deleted list, there should not be a row in the referring table.


procedure TMemDBForeignKeyPersistent.CreateCheckForeignKeyRowSets(const Tid: TTransactionId; var  Meta: TMemDBFKMeta);
var
  RV: TISRetVal;
begin
  with Meta.Lists do
  begin
    FReferringAdded := TIndexedStoreO.Create;
    FReferredDeleted := TIndexedStoreO.Create;
    FReferredAdded := TIndexedStoreO.Create;
    RV := FReferredAdded.AddIndex(TMemDBRowLookasideIndexNode, @Meta, false);
    if RV <> rvOK then
      raise EMemDBInternalException.Create(S_FKEYS_INTERNAL_7);
  end;

  try
    //N.B. Indexed store gives us a "duplicate key" error code, which we should use.
    CreateReferringAddedList(Meta);
    TrimReferringAddedList(Meta);
    CreateReferredDeletedList(Meta);
    TrimReferredDeletedList(Meta);
    CheckOutstandingCrossRefs(Meta);
  finally
    with Meta.Lists do
    begin
      FReferringAdded.Free;
      FReferredDeleted.Free;
      FReferredAdded.Free;
    end;
  end;
end;

function TMemDBForeignKeyPersistent.HandleAPITableRename(const Tid: TTransactionId; OldName, NewName: string): boolean;
var
  FKMeta: TMemDBForeignKeyMetadata;
  P: TMemDBStreamable;
  SelLatest: TBufSelector;
  bufSel: TABSelType;
begin
  result := false;
  P := Metadata.GetPinLatest(TId, bufSel, pinEvolve);
  SelLatest := MakeLatestBufSelector(TId);
  if AssignedNotSentinel(P) then
  begin
    FKMeta := Metadata as TMemDBForeignKeyMetadata;
    if OldName = FKMeta.Referer[fkTable, SelLatest, pinEvolve] then
    begin
      FKMeta.SetReferer(Tid, fkTable, NewName);
      result :=  true;
    end;
    if OldName = FKMeta.Referred[fkTable, SelLatest, pinEvolve] then
    begin
      FKMeta.SetReferred(Tid, fkTable, NewName);
      result := true;
    end;
  end;
end;

procedure TMemDBForeignKeyPersistent.CheckAPITableDelete(const Tid: TTransactionId; TableName: string);
var
  FKMeta: TMemDBForeignKeyMetadata;
  SelLatest: TBufSelector;
  P: TMemDBStreamable;
  bufSel: TABSelType;
begin
  SelLatest := MakeLatestBufSelector(Tid);
  P := Metadata.GetPinLatest(Tid, bufSel, pinEvolve);
  if AssignedNotSentinel(P) then
  begin
    FKMeta := Metadata as TMemDBForeignKeyMetadata;
    //Looks funny, but foreign key references cannot be moved from one place
    //to another. After multiple renames, should still be able to refer
    //to a table by its old name....
    if (TableName = FKMeta.Referer[fkTable, SelLatest, pinEvolve]) or
       (TableName = FKMeta.Referred[fkTable, SelLatest, pinEvolve]) then
      raise EMemDBAPIException.Create(S_FK_REFERENCES_TABLE);
  end;
end;

function TMemDBForeignKeyPersistent.HandleAPIIndexRename(const Tid:TTransactionId; IsoDeterminedTableName, OldName, NewName: string): boolean;
var
  FKMeta: TMemDBForeignKeyMetadata;
  SelLatest: TBufSelector;
  P: TMemDBStreamable;
  bufSel: TABSelType;
begin
  result := false;
  SelLatest := MakeLatestBufSelector(Tid);
  P := Metadata.GetPinLatest(Tid, bufSel, pinEvolve);
  if AssignedNotSentinel(P) then
  begin
    FKMeta := Metadata as TMemDBForeignKeyMetadata;
    if IsoDeterminedTableName = FKMeta.Referer[fkTable, SelLatest, pinEvolve] then
    begin
      if OldName = FKMeta.Referer[fkIndex, SelLatest, pinEvolve] then
      begin
        FKMeta.SetReferer(TId,fkIndex, NewName);
        result :=  true;
      end;
    end;
    if IsoDeterminedTableName = FKMeta.Referred[fkTable, SelLatest, pinEvolve] then
    begin
      if OldName = FKMeta.Referred[fkIndex, SelLatest, PinEvolve] then
      begin
        FKMeta.SetReferred(TId,fkIndex, NewName);
        result :=  true;
      end;
    end;
  end;
end;

procedure TMemDBForeignKeyPersistent.CheckAPIIndexDelete(const Tid:TTransactionId; IsoDeterminedTableName, IndexName: string);
var
  FKMeta: TMemDBForeignKeyMetadata;
  P: TMemDBStreamable;
  bufSel: TABSelType;
  SelLatest: TBufSelector;
begin
  P := Metadata.GetPinLatest(TId, bufSel, pinEvolve);
  SelLatest := MakeLatestBufSelector(Tid);
  if AssignedNotSentinel(P) then
  begin
    FKMeta := Metadata as TMemDBForeignKeyMetadata;
    //Looks funny, but foreign key references cannot be moved from one place
    //to another. After multiple renames, should still be able to refer
    //to a table by its old name....
    if IsoDeterminedTableName = FKMeta.Referer[fkTable, SelLatest, pinEvolve] then
    begin
      if IndexName = FKMeta.Referer[fkIndex, SelLatest, pinEvolve] then
        raise EMemDBAPIException.Create(S_FK_REFERENCES_INDEX);
    end;
    if IsoDeterminedTableName = FKMeta.Referred[fkTable, SelLatest, pinEvolve] then
    begin
      if IndexName = FKMeta.Referred[fkIndex, SelLatest, pinEvolve] then
        raise EMemDBAPIException.Create(S_FK_REFERENCES_INDEX);
    end;
  end;
end;

{ TMemDBRow }

constructor TMemDBRow.Create;
begin
  inherited;
  FProxy := TMemDBRowProxy.Create;
  FProxy.Proxy := self;
  SetListCreateClass(TMemRowFields);
end;

procedure TMemDBRow.Init(Table: TMemDBTablePersistent; const Guid: TGUID);
begin
  self.FTable := Table;
  self.FRowID := Guid;
{$IFDEF USE_STRIPED_LOCK}
  self.FLock.Init(Guid, sizeof(Guid));
{$ENDIF}
end;

procedure TMemDBRow.DCPHandle(const Update: TReferenceUpdate);
begin
  FTable.RowDCPHandleAndForward(self, Update);
end;

procedure TMemDBRow.CPTidHandle(const Update: TTidUpdate);
begin
  FTable.RowCPTidHandleAndForward(self, Update);
end;

function TMemDBRow.CheckFormatAgainstMeta(const Tid: TTransactionId; AB: TAbSelType; MD: TMemTableMetadataItem; PinReason: TPinReason): boolean;
var
  MetaFieldDefs: TMemStreamableList;
begin
  if NotAssignedOrSentinel(MD) then
    MetaFieldDefs := nil
  else
    MetaFieldDefs := MD.FieldDefs;
  result := CheckFormatAgainstMetaDefs(Tid, AB, MetaFieldDefs, PinReason);
end;

class function TMemDBRow.StaticCheckFormatAgainstMeta(Data: TMemDBStreamable; MD: TMemTableMetadataItem): boolean;
var
  MetaFieldDefs: TMemStreamableList;
begin
  if NotAssignedOrSentinel(MD) then
    MetaFieldDefs := nil
  else
    MetaFieldDefs := MD.FieldDefs;
  result := StaticCheckFormatAgainstMetaDefs(Data, MetaFieldDefs);
end;

class function TMemDBRow.StaticCheckFormatAgainstMetaDefs(Data: TMemDBStreamable; MetaFieldDefs: TMemStreamableList): boolean;
var
  Def: TMemDBStreamable;
  DataFields: TMemStreamableList;
  DataCount,DefCount, i: integer;
  DataField: TMemFieldData;
  FieldDef: TMemFieldDef;
begin
  DataFields := nil;
  if NotAssignedorSentinel(Data) then
    DataCount := 0
  else
  begin
    DataFields := Data as TMemStreamableList;
    DataCount := DataFields.Count;
  end;
  if NotAssignedOrSentinel(MetaFieldDefs) then
    DefCount := 0
  else
    DefCount := MetaFieldDefs.Count;
  //Expect delete sentinel ordering etc to be the same between the two
  //sets if they exist, so gross counts and sentinel placement should be the same.
  if DataCount <> DefCount then
  begin
    result := false;
    exit;
  end;
  for i := 0 to Pred(DataCount) do
  begin
    Data := DataFields.Items[i];
    Def := MetaFieldDefs.Items[i];
    Assert(Assigned(Data));
    Assert(Assigned(Def));
    //Expect possible sentinels, but not NULL.
    if (Data is TMemDeleteSentinel) <> (Def is TMemDeleteSentinel) then
    begin
      result := false;
      exit;
    end;
    if not (Data is TMemDeleteSentinel) then
    begin
      DataField := Data as TMemFieldData;
      FieldDef := Def as TMemFieldDef;
      if DataField.FDataRec.FieldType <> FieldDef.FieldType then
      begin
        result := false;
        exit;
      end;
    end;
  end;
  result := true;
end;

function TMemDBRow.CheckFormatAgainstMetaDefs(const Tid: TTransactionId; AB: TAbSelType; MetaFieldDefs: TMemStreamableList; PinReason: TPinReason): boolean;
var
  Data: TMemDBStreamable;
  bufSel: TAbSelType;
begin
  Data := nil;
  case AB of
    abCurrent: Data := PinCurrent(Tid, PinReason);
    abNext: Data := GetNext(Tid);
    abLatest: Data := GetPinLatest(Tid, bufSel, PinReason);
  else
    Assert(false);
  end;
  result := StaticCheckFormatAgainstMetaDefs(Data, MetaFieldDefs);
end;

procedure TMemDBRow.ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  Cur, Nxt: TMemDBStreamable;
  Added, Changed, Deleted, Null: boolean;
begin
  Cur := GetCurUnderCommitLock;
  Nxt := GetNext(Tid);
  ChangeFlagsFromPinned(Cur, Nxt, Added, Changed, Deleted, Null);
  if Added or Changed or Deleted then
  begin
    WrTag(Stream, mstRowStartV2);
    WrGuid(Stream, RowId);
    inherited;
    WrTag(Stream, mstRowEnd);
  end;
end;

procedure TMemDBRow.ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
begin
  WrTag(Stream, mstRowStartV2);
  WrGuid(Stream, RowId);
  inherited;
  WrTag(Stream, mstRowEnd);
end;

procedure TMemDBRow.FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  StreamRowGuid: TGUID;
  CheckItemCurrent, CheckItemNext: TMemStreamableList;
  Cur, Nxt: TMemDbStreamable;
begin
  ExpectTag(Stream, mstRowStartV2);
  StreamRowGUID := RdGuid(Stream);
  if CompareGuids(RowId, StreamRowGUID) <> 0 then
    raise EMemDBInternalException.Create(S_ROW_IDS_DISAGREE);
  inherited;
  ExpectTag(Stream, mstRowEnd);
  Cur := GetCurUnderCommitLock;
  Nxt := GetNext(PseudoTid);
  if AssignedNotSentinel(Cur) then
    CheckItemCurrent := Cur as TMemStreamableList
  else
    CheckItemCurrent := nil;
  if AssignedNotSentinel(Nxt) then
    CheckItemNext := Nxt as TMemStreamableList
  else
    CheckItemNext := nil;
  CheckABStreamableListChange(CheckItemCurrent, CheckItemNext);
end;

procedure TMemDBRow.FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  StreamRowGUID: TGUID;
  Cur, Nxt: TMemDBStreamable;
begin
  ExpectTag(Stream, mstRowStartV2);
  StreamRowGUID := RdGuid(Stream);
  if CompareGuids(RowId, StreamRowGuid) <> 0 then
    raise EMemDBInternalException.Create(S_ROW_IDS_DISAGREE);
  inherited;
  ExpectTag(Stream, mstRowEnd);
  //Assuming no delete sentinels in A/B top level copies, and every row is an add.
  Cur := GetCurUnderCommitLock;
  Nxt := GetNext(PseudoTid);
  if AssignedNotSentinel(Cur)
    or (NotAssignedOrSentinel(Nxt)) then
    raise EMemDbInternalException.Create(S_JOURNAL_ROW_NOT_NEW);
  CheckABStreamableListChange(nil, Nxt as TMemStreamableList);
end;

//Assumption here is all stuff TidLocal is in local thread, so
//no concurrency to worry about, except with the nasty issue
//of index nodes in not-fully-local trees going away:

//We can't always unambiguously determine whether an INode is reachable from
//a tree without doing a top-down search.

//Also you'd think that we just have a pair of possible nodes to worry
//about, but that's not the case: Root index changing (cur / nxt) can be
//going on at the same time, so we'll end up with a candidate list of nodes,
//some possibly ephemeral, but we know that only one tree delete should succeed.
procedure TMemDBRow.MakeCandidateIPins(Index: TMemDBIndexGeneric; var List: TList);
var
  GIndex: TMemDBIndexGeneric;
  Pin, MatchPin: PMemDbIndexPin;
  Match: boolean;
  i: integer;
begin
  Assert(Assigned(Index));
  GIndex := Index.ParentIndex;
  if not Assigned(List) then
    List := TList.Create
  else
    List.Count := 0;
  try
    LockSelf;
    try
      Pin := PMemDBIndexPin(self.FIndexPins.FLink.Owner);
      while Assigned(Pin) do
      begin
        Match := (Pin.INode.OriginalIndex = Index) or
        (Assigned(GIndex) and (Pin.INode.OriginalIndex = GIndex));
        if Match then
        begin
          MatchPin := self.HoldIndexPinInLock(Pin);
          if Assigned(MatchPin) then
            List.Add(MatchPin);
        end;
        Pin := PMemDbIndexPin(Pin.Link.FLink.Owner);
      end;
    finally
      UnlockSelf;
    end;
    //If local index search, then put the local one first,
    //else we have no idea which INode it is.
    if Assigned(GIndex) then
    begin
      Match := false;
      for i  := 0 to Pred(List.Count) do
      begin
        MatchPin := PMemDbIndexPin(List.Items[i]);
        if MatchPin.INode.OriginalIndex = Index then
        begin
          if Match then //Check its the only one.
            raise EMemDbInternalException.Create(S_INDEX_PIN_COLLATION_BAD);
          Match := true;
          if (i <> 0) and (List.Count > 1) then
          begin
            //Swap with item 0.
            List.Items[i] := List.Items[0];
            List.Items[0] := MatchPin;
          end;
        end;
      end;
    end;
  except
    while List.Count > 0 do
    begin
      ReleaseIndexPinOutsideLock(PMemDbIndexPin(List.Items[Pred(List.Count)]), nil);
      List.Delete(Pred(List.Count));
    end;
    raise;
  end;
end;

procedure TMemDBRow.RemoveFromLocalIndex(TidLocal: TTidLocal; Index: TMemDbIndexGeneric; var ListTmp: TList);
var
  Pin: PMemDbIndexPin;
begin
  Pin := TidLocal.GetIPinForIndex(self, Index, abCurrent, ListTmp);
  try
    if not Assigned(Pin) then
        raise EMemDBException.Create(S_LOCAL_INDEX_DELETION_BAD_1);
        //Can be deleted by other API object in same transaction ...
    if not Index.Remove(abCurrent, Pin.INode) then
        raise EMemDBInternalException.Create(S_LOCAL_INDEX_DELETION_BAD_2);
  finally
    if Assigned(Pin) then
      ReleaseIndexPinOutsideLock(Pin, nil);
  end;
end;

procedure TMemDBRow.RemoveFromLocalIndices(TidLocal: TTidLocal);
var
  Index: TMemDbIndexGeneric;
  i: integer;
  ListTmp: TList;
begin
  ListTmp := nil;
  try
    for i := -1 to Pred(TidLocal.FLocalIndexCopies.Count) do
    begin
      if i < 0 then
        Index:= TidLocal.FInternalIndexCopy
      else
        Index := TidLocal.FLocalIndexCopies.Items[i] as TMemDbIndex;
      //Not rolled back if this fails part way: see note above.
      RemoveFromLocalIndex(TidLocal, Index, ListTmp);
    end;
  finally
    ListTmp.Free;
  end;
end;

procedure TMemDBRow.AddToLocalIndices(TidLocal: TTidLocal);
var
  Index: TMemDbIndexGeneric;
  Pin: PMemDbIndexPin;
  INode: TMemDbIndexLeafGeneric;
  i, j: integer;
  LastAdded: integer;
  ListTmp: TList;
begin
  //Because of index de-duplication, we can't determine duplicate addition via
  //inode. However, because the index is local, we can be sure there
  //should not be any candidate IPins with our local index as the original index.
  ListTmp := nil;
  LastAdded := -2; //Indices -1 .. LastAdded have had this row added.
  try
    try
      for i := -1 to Pred(TidLocal.FLocalIndexCopies.Count) do
      begin
        if i < 0 then
          Index:= TidLocal.FInternalIndexCopy
        else
          Index := TidLocal.FLocalIndexCopies.Items[i] as TMemDbIndex;

{$IFOPT C+}
        //This pre-check is a bit expensive for a release build.
        Pin := TidLocal.GetIPinForIndex(self, Index, abCurrent, ListTmp);
        if Assigned(Pin) then
        begin
          try
            Assert(Pin.INode.OriginalIndex = Index);
            raise EMemDBInternalException.Create(S_LOCAL_INDEX_INSERTION_DUPLICATE);
          finally
            ReleaseIndexPinOutsideLock(Pin, nil);
          end;
        end;
{$ENDIF}
        //OK, we're in with a chance of a good insertion.
        if i < 0 then
          INode := TMemDBInternalIndexLeaf.Create
        else
          INode := TMemDbIndexLeaf.Create;
        try
          if not self.PinForIndex(TidLocal.FTid, TABSelType.abLatest, INode) then
            raise EMemDbInternalException.Create(S_LOCAL_INDEX_INSERTION_BAD_1);
          if not Index.Add(abCurrent, INode) then
            raise EMemDbInternalException.Create(S_LOCAL_INDEX_INSERTION_BAD_2);
          LastAdded := i;
        finally
          INode.Release;
        end;
      end;
    except
      //Roll back a partial addition by removal.
      for j := LastAdded downto -1 do
      begin
        if j < 0 then
          Index:= TidLocal.FInternalIndexCopy
        else
          Index := TidLocal.FLocalIndexCopies.Items[j] as TMemDbIndex;
        //No exception handler here, failure is in itself an error,
        //(this should work), happy for internal exception to mask original.
        RemoveFromLocalIndex(TidLocal, Index, ListTmp);
      end;
      raise;
    end;
  finally
    ListTmp.Free;
  end
end;

{ TMemDBEntityMetadata }

constructor TMemDbEntityMetadata.Create;
begin
  inherited;
  SetListCreateClass(TMemStreamableList);
end;

procedure TMemDBEntityMetadata.Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean);
begin
  FEntity := Parent as TMemDBEntity;
  inherited;
  //Child classes create and set initial metadata item, incrementing refs.
end;

procedure TMemDBEntityMetadata.DCPHandle(const Update: TReferenceUpdate);
begin
  FEntity.MetadataDCPHandle(self, Update);
  inherited;
end;

{ TMemDbTableMetadata }

procedure TMemDbTableMetadata.Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean);
var
  MTI: TMemTableMetadataItem;
begin
  inherited; //Parenting needs to be assigned first for reffing to work
  if DSName then
  begin
    MTI := TMemTableMetadataItem.Create;
    MTI.EntityName := Name;
    DirectSetNext(Tid, MTI);
  end;
end;

procedure TMemDbTableMetadata.CheckABListChanges(const Tid: TTransactionId);
var
  C, N: TMemDBStreamable;
  Cur, Nxt: TMemTableMetadataItem;
  CurF, NextF, CurI, NextI: TMemStreamableList;
begin
  C := PinCurrent(Tid, pinFinalCheck);
  N := GetNext(Tid);
  if AssignedNotSentinel(C) then
    Cur := C as TMemTableMetadataItem
  else
    Cur := nil;
  if AssignedNotSentinel(N) then
    Nxt := N as TMemTableMetadataItem
  else
    Nxt := nil;
  if Assigned(Cur) then
  begin
    CurF := Cur.FieldDefs;
    CurI := Cur.IndexDefs;
  end
  else
  begin
    CurF := nil;
    CurI := nil;
  end;
  if Assigned(Nxt) then
  begin
    NextF := Nxt.FieldDefs;
    NextI := Nxt.IndexDefs;
  end
  else
  begin
    NextF := nil;
    NextI := nil;
  end;
  //Assuming no delete sentinels in A/B top level copies, but delete
  //sentinels in lists.
  CheckABStreamableListChange(CurF, NextF);
  CheckABStreamableListChange(CurI, NextI);
end;

procedure TMemDbTableMetadata.PreCommit(const Tid: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
begin
  inherited;
  CheckABListChanges(Tid);
end;

function FieldsByNamesInt(MetadataCopy: TMemTableMetadataItem; const Names:TMDBFieldNames; var AbsIndexes: TFieldOffsets): TMemFieldDefs;
var
  i: integer;
  SomeData: boolean;
begin
  SetLength(result, Length(Names));
  SetLength(AbsIndexes, Length(Names));
  SomeData := false;
  for i := 0 to Pred(Length(Names)) do
  begin
    result[i] := FieldByNameInt(MetadataCopy, Names[i], Absindexes[i]);
    SomeData := SomeData or (Assigned(result[i]));
  end;
  if not SomeData then
  begin
    SetLength(result, 0);
    SetLength(AbsIndexes, 0);
  end;
end;

function FieldByNameInt(MetadataCopy: TMemTableMetadataItem; const Name:string; var AbsIndex: integer): TMemFieldDef;
var
  Field: TMemFieldDef;
  i: integer;
begin
  result := nil;
  AbsIndex := -1;
  for i := 0 to Pred(MetadataCopy.FieldDefs.Count) do
  begin
    Assert(Assigned(MetadataCopy.FieldDefs.Items[i]));
    if not (MetadataCopy.FieldDefs.Items[i] is TMemDeleteSentinel) then
    begin
      Field := MetadataCopy.FieldDefs.Items[i] as TMemFieldDef;
      if Field.FieldName = Name then
      begin
        AbsIndex := i;
        result := Field;
        exit;
      end;
    end;
  end;
end;

function IndexByNameInt(MetadataCopy: TMemTableMetadataItem; const Name:string; var AbsIndex: integer): TMemIndexDef;
var
  Index: TMemIndexDef;
  i: integer;
begin
  result := nil;
  AbsIndex := -1;
  for i := 0 to Pred(MetadataCopy.IndexDefs.Count) do
  begin
    Assert(Assigned(MetadataCopy.IndexDefs.Items[i]));
    if not (MetadataCopy.IndexDefs.Items[i] is TMemDeleteSentinel) then
    begin
      Index := MetadataCopy.IndexDefs.Items[i] as TMemIndexDef;
      if Index.IndexName = Name then
      begin
        AbsIndex := i;
        result := Index;
        exit;
      end;
    end;
  end;
end;

procedure TMemDBTableMetadata.InvalidateCachedCur(const Tid: TTransactionId);
begin
  (FEntity as TMemDBTablePersistent).InvalidateCachedCur(Tid);
end;

procedure TMemDBTableMetadata.InvalidateCachedNxtTid(const Tid: TTransactionId);
begin
  (FEntity as TMemDBTablePersistent).InvalidateCachedNxtTid(Tid);
end;

{ TMemDBForeignKeyMetadata }

function TMemDbForeignKeyMetadata.GetReferer(RT: TMemDBFKRefType; const AB: TBufSelector; Reason: TPinReason):string;
var
  Meta: TMemForeignKeyMetadataItem;
  P: TMemDBStreamable;
  BufSel: TABSelType;

begin
  case AB.SelType of
    abCurrent: P := PinCurrent(AB.TId, Reason);
    abNext: P := GetNext(AB.TId);
    abLatest: P := GetPinLatest(AB.TId, bufSel, Reason);
  else
    Assert(false);
    P := nil;
  end;
  Assert(AssignedNotSentinel(P));
  Meta := P as TMemForeignKeyMetadataItem;
  case RT of
    fkTable: result := Meta.TableReferer;
    fkIndex: result := Meta.IndexReferer;
  else
    Assert(false);
  end;
end;

function TMemDbForeignKeyMetadata.GetReferred(RT: TMemDBFKRefType; const AB: TBufSelector; Reason: TPinReason):string;
var
  Meta: TMemForeignKeyMetadataItem;
  P: TMemDBStreamable;
  BufSel: TABSelType;
begin
  case AB.SelType of
    abCurrent: P := PinCurrent(AB.TId, Reason);
    abNext: P := GetNext(AB.TId);
    abLatest: P := GetPinLatest(AB.TId, bufSel, Reason);
  else
    Assert(false);
    P := nil;
  end;
  Assert(AssignedNotSentinel(P));
  Meta := P as TMemForeignKeyMetadataItem;
  case RT of
    fkTable: result := Meta.TableReferred;
    fkIndex: result := Meta.IndexReferred;
  else
    Assert(false);
  end;
end;

procedure TMemDBForeignKeyMetadata.ConsistencyCheck(const Tid: TTRansactionId);
var
  Meta: TMemForeignKeyMetadataItem;
  P: TMemDBStreamable;
  BufSel:TABSelType;
begin
  P := GetPinLatest(Tid, BufSel, pinFinalCheck);
  if AssignedNotSentinel(P) then
  begin
    Meta := P as TMemForeignKeyMetadataItem;
    if (Length(Meta.TableReferer) = 0)
      or (Length(Meta.TableReferred) = 0)
      or (Length(Meta.IndexReferer) = 0)
      or (Length(Meta.IndexReferred) = 0) then
      raise EMemDBInternalException.Create(S_FK_FIELD_MISSING);
  end;
  //Probably don't check whether refs etc are really valid here,
  //can do that in the pre-commit check when we need to use them.
end;


procedure TMemDbForeignKeyMetadata.Init(const Tid: TTransactionId; Parent: TObject; Name:string; DSName: boolean);
var
  MTI: TMemForeignKeyMetadataItem;
begin
  inherited; //Parenting needs to be assigned first for reffing to work
  if DSName then
  begin
    MTI := TMemForeignKeyMetadataItem.Create;
    MTI.EntityName := Name;
    DirectSetNext(Tid, MTI);
  end;
end;

procedure TMemDbForeignKeyMetadata.SetReferer(const Tid: TTransactionId; RT: TMemDBFKRefType; Referer: string);
var
  Meta: TMemForeignKeyMetadataItem;
begin
  RequestChange(Tid);
  Meta := GetNext(Tid) as TMemForeignKeyMetadataItem;
  case RT of
    fkTable: Meta.TableReferer := Referer;
    fkIndex: Meta.IndexReferer := Referer;
  else
    Assert(false);
  end;
end;

procedure TMemDbForeignKeyMetadata.SetReferred(const Tid: TTRansactionId; RT: TMemDBFKRefType; Referred: string);
var
  Meta: TMemForeignKeyMetadataItem;
begin
  RequestChange(Tid);
  Meta := GetNext(Tid) as TMemForeignKeyMetadataItem;
  case RT of
    fkTable: Meta.TableReferred := Referred;
    fkIndex: Meta.IndexReferred := Referred;
  else
    Assert(false);
  end;
end;

{ TMemDBEntityProxy }

constructor TMemDBEntityProxy.Create;
begin
  inherited;
  DLItemInitObj(self, @FSiblings);
  //FLock, list, init done elsewhere.
end;

{ TMemDBDatabasePersistent }

procedure TMemDBDatabasePersistent.StartTransaction(const Tid: TTRansactionId; Ctxt: TTXLocalContext);
var
  i: integer;
  ProxI: TMemDBEntityProxy;
  ObjI: TMemDBEntity;
  CtxtLocal: TXTransactionLocalContext;
  EList: TReffedList;
begin
  inherited;
  CtxtLocal := Ctxt as TXTransactionLocalContext;
  //Transaction local entities - the list can vary
  //but the set of non-null entities (from the point of view of this transaction)
  //is protected by commit and meta index locks.

  //Start transaction and/or prepare allocate local structures,
  //and we should rollback / teardown on the basis of the set of entities
  //we have allocated local structures for.

  //Entity list assemble OK here.
  CtxtLocal.SetInitialEntityLists(AssembleEntityList);
  //For EList acquisition inside commit/rollback machinery,
  //use low isolation value to obtain most recent copy of list.
  EList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    for i := 0 to Pred(EList.Count) do
    begin
      ProxI := EList.Items[i] as TMemDBEntityProxy;
      ObjI := ProxI.Proxy as TMemDbEntity;
      //Object should do their own deleted / null checks as appropriate.
      ObjI.StartTransaction(Tid, Ctxt);
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;

type
  TPOPreContext = record
     Tid: TTRansactionId;
     Phase: TMemDBPreCommitPhase;
     Opts: TOptimizeSet;
     Compat: TMemDBCompatOptions;
     Ctxt: TTXLocalContext;
  end;
  PPOPreContext = ^TPOPreContext;

function TMemDBDatabasePersistent.PreCommitParallel(Ref1, Ref2: pointer):pointer;
var
  Entity: TMemDBEntity;
  PreContext: PPOPreContext;
begin
  Entity := TMemDBEntity(Ref1);
  PreContext := PPOPreContext(Ref2);
  FEntityThrottle.Acquire;
  try
    Entity.PreCommit(PreContext.Tid, PreContext.Phase, PreContext.Opts, PreContext.Compat, PreContext.Ctxt);
  finally
    FEntityThrottle.Release;
  end;
  result := nil;
end;

procedure TMemDBDatabasePersistent.PreCommit(const TId: TTransactionId; Phase: TMemDBPreCommitPhase; Opts:TOptimizeSet;  const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  i: integer;
  ProxI: TMemDBEntityProxy;
  ObjI: TMemDBEntity;
  EList, ELCheck: TReffedList;
  IAdded, IChanged, IDeleted, INull: boolean;
  ICur, INxt: TMemDbStreamable;
  ILat: TMemEntityMetadataItem;
  SelType: TABSelType;
  Names: TStringList;
  CtxtLocal: TXTransactionLocalContext;

  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  TPOPre: TPOPreContext;

begin
  //Pre-commit check and no-pin goes from top to bottom.
  inherited;
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  if OptApplies(optEntitiesParallel, Opts) then
  begin
    ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);
    TPOPre.Tid := Tid;
    TPOPre.Phase := Phase;
    TPOPre.Opts := Opts;
    TPOPre.Ctxt := Ctxt;
    TPOPre.Compat := Compat;
  end;

  EList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    case Phase of
      pcpEntitySet: begin
        //Yes there are races between a new entity being created.
        //and the other transaction getting to know about it.
        ELCheck := AssembleEntityList;
        try
          CtxtLocal.ValidateEntityLists(ELCheck);
        finally
          ELCheck.Release;
        end;
      end;
      pcpFKeys: begin
        for i := 0 to Pred(EList.Count) do
        begin
          ProxI := EList.Items[i] as TMemDBEntityProxy;
          ObjI := ProxI.Proxy as TMemDbEntity;
          Assert((ObjI is TMemDBTablePersistent) or (ObjI is TMemDBForeignKeyPersistent));
          if ObjI is TMemDBForeignKeyPersistent then
          begin
            if OptApplies(optEntitiesParallel, Opts) then
            begin
              ParallelAddHandler(PreCommitParallel, ObjI, @TPOPre,
                Handlers, Refs1, Refs2, Excepts, Rets, PCount);
            end
            else
            begin
              //Object should do their own deleted / null checks as appropriate.
              ObjI.PreCommit(Tid, Phase, Opts, Compat, Ctxt);
            end;
          end;
        end;
        if OptApplies(optEntitiesParallel, Opts) and (PCOunt > 0) then
          ExecParallel(Handlers, Refs1, Refs2, Excepts, Rets, @MemDBXlateExceptions);
      end;
      pcpTables: begin
        Names := TStringList.Create;
        try
          for i := 0 to Pred(EList.Count) do
          begin
            ProxI := EList.Items[i] as TMemDBEntityProxy;
            ObjI := ProxI.Proxy as TMemDbEntity;
            ICur := ObjI.Metadata.PinCurrent(Tid, pinFinalCheck);
            INxt := ObjI.Metadata.GetNext(Tid);
            ChangeFlagsFromPinned(ICur, INxt, IAdded, IChanged, IDeleted, INull);
            if not (INull or IDeleted) then
            begin
              ILat := ObjI.Metadata.GetPinLatest(Tid, SelType, pinFinalCheck) as TMemEntityMetadataItem;
              Names.Add(ILat.EntityName);
            end;
          end;
          Names.CaseSensitive := true;
          Names.Sort;
          if Names.Count > 1 then
          begin
            for i := 0 to Pred(Pred(Names.Count)) do
            begin
              if Names[i] = Names[i+1] then
                raise EMemDBConsistencyException.Create(S_COMMMIT_CONSISTENCY_OBJS);
            end;
          end;
        finally
          Names.Free;
        end;
        for i := 0 to Pred(EList.Count) do
        begin
          ProxI := EList.Items[i] as TMemDBEntityProxy;
          ObjI := ProxI.Proxy as TMemDbEntity;
          if ObjI is TMemDBTablePersistent then
          begin
            if OptApplies(optEntitiesParallel, Opts) then
            begin
              ParallelAddHandler(PreCommitParallel, ObjI, @TPOPre,
                Handlers, Refs1, Refs2, Excepts, Rets, PCount);
            end
            else
            begin
              //Object should do their own deleted / null checks as appropriate.
              ObjI.PreCommit(Tid, Phase, Opts, Compat, Ctxt);
            end;
          end;
        end;
        if OptApplies(optEntitiesParallel, Opts) and (PCOunt > 0) then
          ExecParallel(Handlers, Refs1, refs2, Excepts, Rets, @MemDBXlateExceptions);
      end;
    else
      Assert(false);
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;


procedure TMemDBDatabasePersistent.LookaheadHelper(Stream: TStream;
                                                  var ChangeType: TMemDBEntityChangeType;
                                                  var EntityName: string);
var
  Pos: Int64;
  Tag: TMemStreamTag;
  StrChangeType: TMDBChangeType;
begin
  Pos := Stream.Position;
  Tag := RdTag(Stream);
  case Tag of
    mstTableStart:
    begin
      Tag := RdTag(Stream);
      case Tag of
        mstTableUnchangedName:
        begin
          EntityName := RdStreamString(Stream);
          ChangeType := mectChangedDataTable;
        end;
        mstDblBufferedStart:
        begin
          StrChangeType := RdStreamChangeType(Stream);
          case StrChangeType of
            mctAdd, mctChange, mctDelete:
            begin
              Tag := RdTag(Stream);
              if Tag <> mstTableMetadataStart then
                raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
              Tag := RdTag(Stream);
              if Tag <> mstEntityMetadataStart then
                raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
              //New entity name for add, existing name for change, delete.
              EntityName := RdStreamString(Stream);
              if StrChangeType = mctAdd then
                ChangeType := mectNewTable
              else
                ChangeType := mectChangedDeletedEntity;
            end;
          else
            raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
          end;
        end;
      else
        raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
      end;
    end;
    mstFkStart:
    begin
      Tag := RdTag(Stream);
      if Tag <> mstDblBufferedStart then
        raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
      StrChangeType := RdStreamChangeType(Stream);
      case StrChangeType of
        mctAdd, mctChange, mctDelete:
        begin
          Tag := RdTag(Stream);
          if not (Tag in [mstFKMetadataStart, mstFKMetadataStart2]) then
            raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
          Tag := RdTag(Stream);
          if Tag <> mstEntityMetadataStart then
            raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
          //New entity name for add, existing name for change, delete.
          EntityName := RdStreamString(Stream);
          if StrChangeType = mctAdd then
            ChangeType := mectNewFK
          else
            ChangeType := mectChangedDeletedEntity;
        end;
      else
        raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
      end;
    end;
  else
    raise EMemDBException.Create(S_DATABASE_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
  end;
  Stream.Seek(Pos, TSeekOrigin.soBeginning);
end;

type
  TPOPrepareContext = record
    Tid: TTransactionId;
    Opts: TOptimizeSet;
    FromScratch: boolean;
    Compat: TMemDBCompatOptions;
    Ctxt: TTXLocalContext
  end;
  PPOPrepareContext = ^TPOPrepareContext;

function TMemDBDatabasePersistent.PrepareParallel(Ref1, Ref2: pointer):pointer;
var
  Entity: TMemDBEntity;
  PContext: PPOPrepareContext;
begin
  Entity := TMemDBEntity(Ref1);
  PContext := PPOPrepareContext(Ref2);
  FEntityThrottle.Acquire;
  try
    Entity.Prepare(PContext.Tid, PContext.Opts, PContext.FromScratch, PContext.Compat, PContext.Ctxt);
  finally
    FEntityThrottle.Release;
  end;
  result := nil;
end;

procedure TMemDBDatabasePersistent.Prepare(const Tid: TTransactionId; Opts:TOptimizeSet;  FromScratch: boolean; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  Prox: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  i: integer;
  CtxtLocal: TXTransactionLocalContext;
  EList: TReffedList;

  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  TPOPre: TPOPrepareContext;

begin
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  if OptApplies(optEntitiesParallel, Opts) then
  begin
    ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);
    TPOPre.Tid := Tid;
    TPOPre.Opts := Opts;
    TPOPre.FromScratch := FromScratch;
    TPOPre.Compat := Compat;
    TPOPre.Ctxt := Ctxt;
  end;

  EList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Prox := EList.Items[i] as TMemDBEntityProxy;
      Entity := Prox.Proxy as TMemDBEntity;
      if OptApplies(optEntitiesParallel, Opts) then
      begin
        ParallelAddHandler(PrepareParallel, Entity, @TPOPre,
          Handlers, Refs1, Refs2, Excepts, Rets, PCount);
      end
      else
        Entity.Prepare(Tid, Opts, FromScratch, Compat, Ctxt);
    end;
    if OptApplies(optEntitiesParallel, Opts) and (PCount > 0) then
      ExecParallel(Handlers, Refs1, refs2, Excepts, Rets, @MemDBXlateExceptions);
  finally
    CTxtLocal.PutEntityList(EList);
  end;
end;

procedure TMemDBDatabasePersistent.ToJournal(const Tid: TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  Prox: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  i: integer;
  StartPos, EndPos, i64: int64;
  CtxtLocal: TXTransactionLocalContext;
  EList: TReffedList;
begin
  StartPos := Stream.Position;
  WrTag(Stream, mstDBStartV2);
  //Size hint.
  i64 := 0;
  Stream.WriteBuffer(i64, sizeof(i64));
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  EList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Prox := EList.Items[i] as TMemDBEntityProxy;
      Entity := Prox.Proxy as TMemDBEntity;
      Entity.ToJournal(Tid, Stream, Compat, Ctxt);
    end;
    WrTag(Stream, mstDBEnd);
  finally
    CtxtLocal.PutEntityList(EList);
  end;

  //Fixup size hint.
  //Twist, NullStream really doesn't like being read from.
  if not (Stream is TNullStream) then
  begin
    EndPos := Stream.Position;
    Stream.Seek(StartPos, soFromBeginning);
    ExpectTag(Stream, mstDBStartV2);
    i64 := EndPos - StartPos;
    Stream.WriteBuffer(i64, sizeof(i64));
    Stream.Seek(EndPos, soFromBeginning);
  end;
end;

procedure TMemDBDatabasePersistent.ToScratch(const PseudoTid:TTransactionId; Stream: TStream; const Compat: TMemDBCompatOptions; Ctxt: TTXLocalContext);
var
  Proxy: TMemDbEntityProxy;
  Entity: TMemDbEntity;
  i: integer;
  StartPos, EndPos, i64: int64;
  CtxtLocal: TXTransactionLocalContext;
  EList: TReffedList;

begin
  StartPos := Stream.Position;
  WrTag(Stream, mstDBStartV2);
  //Size hint.
  i64 := 0;
  Stream.WriteBuffer(i64, sizeof(i64));
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  //There are arguments for making this PseduoTid.Iso,
  //but it doesn't make any practical difference.
  EList := CTxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDbEntityProxy;
      Entity := Proxy.Proxy as TMemDbEntity;
      Entity.ToScratch(PseudoTid, Stream, Compat, Ctxt);
    end;
    WrTag(Stream, mstDBEnd);
  finally
    CTxtLocal.PutEntityList(EList);
  end;

  //Fixup size hint.
  //Twist, NullStream really doesn't like being read from.
  if not (Stream is TNullStream) then
  begin
    EndPos := Stream.Position;
    Stream.Seek(StartPos, soFromBeginning);
    ExpectTag(Stream, mstDBStartV2);
    i64 := EndPos - StartPos;
    Stream.WriteBuffer(i64, sizeof(i64));
    Stream.Seek(EndPos, soFromBeginning);
  end;
end;

procedure TMemDBDatabasePersistent.FromJournal(const PseudoTid: TTransactionId; Stream: TStream; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  StrPos, i64: int64;
  NxtTag: TMemStreamTag;
  ChangeType: TMemDBEntityChangeType;
  EntityName: string;
  DBU: TMemDBEntity;
  DBUMeta: TMemDBStreamable;
  CtxtLocal: TXTransactionLocalContext;
begin
  CTxtLocal := CTxt as TXTransactionLocalContext;
  NxtTag := RdTag(Stream);
  if not (NxtTag in [mstDBStart, mstDBStartV2]) then
    raise EMemDBException.Create(S_WRONG_TAG);
  if (NxtTag = mstDBStartV2) then
    Stream.ReadBuffer(i64, sizeof(i64));

  StrPos := Stream.Position;
  NxtTag := RdTag(Stream);
  while NxtTag <> mstDBEnd do
  begin
    Stream.Seek(StrPos, TSeekOrigin.soBeginning);
    LookaheadHelper(Stream, ChangeType, EntityName);
    case ChangeType of
      mectNewTable,
      mectNewFK:
      begin
        //In these cases, lookahead helper should be returning the
        //new entity name.
        DBU := EntitiesByName(MakeLatestBufSelector(PseudoTid), EntityName, pinEvolve, Ctxt, true);
        if Assigned(DBU) then
        begin
          DBU.FProxy.Release;
          raise EMemDbException.Create(S_JOURNAL_REPLAY_DUP_INST_ENTITY);
        end;

        if ChangeType = mectNewTable then
          DBU := TMemDBTable.Create
        else
          DBU := TMemDBForeignKey.Create;

        DBU.Init(PseudoTid, self, EntityName, false);

        //Journal replay, add only local txion entity list
        DBU.StartTransaction(PseudoTid, Ctxt);
        CTxtLocal.AddEntityProxyToRegistered(DBU.Proxy);
        CTxtLocal.AddEntityProxyToSnapshot(DBU.Proxy);

        DBU.FromJournal(PseudoTid, Stream, Ctxt, ReplayDets); //should inc ref.
        Assert(Assigned(DBU.Metadata.GetNext(PseudoTid)));
        Assert(not (DBU.Metadata.GetNext(PseudoTid) is TMemDeleteSentinel));
        DBU.Proxy.Release;
      end;
      mectChangedDeletedEntity, mectChangedDataTable:
      begin
        //In these cases, lookahead helper should be returning the
        //current entity name.

        //Not all the renaming is checked here, we'll do that in the pre-commit check.
        DBU := EntitiesByName(MakeCurrentBufSelector(PseudoTid), EntityName, pinEvolve, Ctxt, true);
        if Assigned(DBU) then
        begin
          DBU.FromJournal(PseudoTid, Stream, Ctxt, ReplayDets);
          DBUMeta := DBU.Metadata.GetNext(PseudoTid);
          Assert(Assigned(DBUMeta) = (ChangeType = mectChangedDeletedEntity));
          DBU.FProxy.Release;
        end
        else
          raise EMemDBException.Create(S_JOURNAL_REPLAY_NAMES_INCONSISTENT);
      end
    else
      raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
    end;
    StrPos := Stream.Position;
    NxtTag := RdTag(Stream);
  end;
end;

procedure TMemDBDatabasePersistent.FromScratch(const PseudoTid: TTransactionId; Stream: TStream; Opts:TOptimizeSet; Ctxt: TTXLocalContext; const ReplayDets: TMemDBJournalReplayDetails);
var
  StrPos, i64: int64;
  NxtTag: TMemStreamTag;
  ChangeType: TMemDBEntityChangeType;
  EntityName: string;
  DBU: TMemDBEntity;
  LatestSel: TBufSelector;
  CtxtLocal: TXTransactionLocalContext;
begin
  CtxtLocal := CTxt as TXTransactionLocalContext;
  NxtTag := RdTag(Stream);
  if not (NxtTag in [mstDBStart, mstDBStartV2]) then
    raise EMemDBException.Create(S_WRONG_TAG);
  if (NxtTag = mstDBStartV2) then
    Stream.ReadBuffer(i64, sizeof(i64));

  StrPos := Stream.Position;
  NxtTag := RdTag(Stream);
  while NxtTag <> mstDBEnd do
  begin
    Stream.Seek(StrPos, TSeekOrigin.soBeginning);
    LookaheadHelper(Stream, ChangeType, EntityName);
    case ChangeType of
      mectNewTable,
      mectNewFK:
      begin
        LatestSel := MakeLatestBufSelector(PseudoTid);
        DBU := EntitiesByName(LatestSel, EntityName, pinEvolve, Ctxt, true);
        if Assigned(DBU) then
        begin
          DBU.FProxy.Release;
          raise EMemDbException.Create(S_JOURNAL_REPLAY_DUP_INST_ENTITY);
        end;

        if ChangeType = mectNewTable then
          DBU := TMemDbTable.Create
        else
          DBU := TMemDBForeignKey.Create;

        DBU.Init(PseudoTid, self, EntityName, false);

        //Serialised journal replay, add only local txion
        DBU.StartTransaction(PseudoTid, Ctxt);
        CTxtLocal.AddEntityProxyToRegistered(DBU.Proxy);
        CTxtLocal.AddEntityProxyToSnapshot(DBU.Proxy);

        DBU.FromScratch(PseudoTid, Stream, Opts, Ctxt, ReplayDets); //Should inc ref on proxy for us.
        Assert(Assigned(DBU.Metadata.GetNext(PseudoTid)));
        Assert(not (DBU.Metadata.GetNext(PseudoTid) is TMemDeleteSentinel));
        DBU.Proxy.Release;
      end
    else
      raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
    end;
    //Variable handling based on lookahead results.
    StrPos := Stream.Position;
    NxtTag := RdTag(Stream);
  end;
end;

function TMemDBDatabasePersistent.AnyChangesForTid(const TId: TTransactionId; Ctxt: TTXLocalContext): boolean;
var
  EntityList, TxList: TReffedList;
  Proxy: TReffedProxy;
  Entity: TMemDbEntity;
  i: integer;
  CtxtLocal: TXTransactionLocalContext;
begin
  //At point where we check any changes for Tid,
  //lists may differ, but expect only changes in entities where the entities
  //are registered for that transaction.
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  //Assemble entity list OK here.
  EntityList := AssembleEntityList;
  TxList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    result := false;
    for i := 0 to Pred(EntityList.Count) do
    begin
      Proxy := EntityList.Items[i] as TReffedProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      //Cross check with entities this transaction can reasonably have altered.
      if TxList.IndexOf(Proxy) >= 0 then
        result := result or Entity.AnyChangesForTid(Tid, Ctxt);
      // Cannot assert state for entities not registered for Txion.
      // See voluminous comment in commit for reasons why.
    end;
  finally
    EntityList.Release;
    CtxtLocal.PutEntityList(TxList);
  end;
end;

function TMemDBDatabasePersistent.AnyChanges(const TId: TTransactionId; Ctxt: TTXLocalContext): boolean;
var
  EntityList, TxList: TReffedList;
  Proxy: TReffedProxy;
  Entity: TMemDbEntity;
  i: integer;
  CtxtLocal: TXTransactionLocalContext;
begin
  //At points where this function called, we do not expect any variance
  //between global entity list, and any transaction local registered lists,
  //serialised at that point.
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  //Assemble entity list Ok here.
  EntityList := AssembleEntityList;
  TxList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  result := false;
  try
    if not EntityList.SameMembers(TxList) then
      raise EMemDBInternalException.Create(S_ENTITY_LIST_CONFUSION_CHECKING_CHANGES);
    for i := 0 to Pred(EntityList.Count) do
    begin
      Proxy := EntityList.Items[i] as TReffedProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      result := result or Entity.AnyChanges(Tid, Ctxt);
    end;
  finally
    EntityList.Release;
    CtxtLocal.PutEntityList(TxList);
  end;
end;

type
  TPOCommitContext = record
    Tid: TTransactionId;
    Phase: TMemDBCommitPhase;
    Opts: TOptimizeSet;
    Ctxt: TTXLocalContext;
  end;
  PPOCommitContext = ^TPOCommitContext;

function TMemDBDatabasePersistent.CommitParallel(Ref1, Ref2: pointer): pointer;
var
  Entity: TMemDBEntity;
  PPOContext: PPOCommitContext;
begin
  Entity := TMemDBEntity(Ref1);
  PPOContext := PPOCommitContext(Ref2);

  FEntityThrottle.Acquire;
  try
    Entity.Commit(PPOContext.Tid, PPOContext.Phase, PPOContext.Opts, PPOContext.Ctxt);
  finally
    FEntityThrottle.Release;
  end;
  result := nil;
end;

procedure TMemDBDatabasePersistent.Commit(const TId: TTransactionId; Phase: TMemDBCommitPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext);
var
  Proxy: TMemDBEntityProxy;
  Entity: TMemDbEntity;
  i: integer;
  CtxtLocal: TXTransactionLocalContext;
  EList: TReffedList;

  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  TPOComm: TPOCommitContext;
  NCache: TMemDbNodeCache;

begin
  inherited;
  CtxtLocal := Ctxt as TXTransactionLocalContext;
  //By this point entity list has been checked as being complete enough.
  if OptApplies(optEntitiesParallel, Opts) then
  begin
    ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);
    TPOComm.Tid := Tid;
    TPOComm.Phase := Phase;
    TPOComm.Opts := Opts;
    TPOComm.Ctxt := Ctxt;
  end;

  EList := CTxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      if OptApplies(optEntitiesParallel, Opts) then
      begin
        ParallelAddHandler(CommitParallel, Entity, @TPOComm,
          Handlers, Refs1, Refs2, Excepts, Rets, PCount);
      end
      else
        Entity.Commit(Tid, Phase, Opts, Ctxt);
    end;
    if OptApplies(optEntitiesParallel, Opts) and (PCount > 0) then
      ExecParallel(Handlers, Refs1, Refs2, Excepts, Rets, @MemDBXlateExceptions);

    if Phase = ccpCleardown then
    begin
      for i := Pred(CTxtLocal.FCacheList.Count) downto 0 do
      begin
        NCache := TMemDBNodeCache(CTxtLocal.FCacheList[i]);
        CTxtLocal.FCacheList.Delete(i);
        NCache.Free;
      end;
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;

type
  TPORollbackContext = record
    Tid: TTransactionId;
    Phase: TMemDBRollbackPhase;
    Opts: TOptimizeSet;
    Ctxt: TTXLocalContext;
  end;
  PPORollbackContext = ^TPORollbackContext;

function TMemDBDatabasePersistent.RollbackParallel(Ref1, Ref2: pointer): pointer;
var
  Entity: TMemDBEntity;
  PPORoll: PPORollbackContext;
begin
  Entity := TMemDBEntity(Ref1);
  PPORoll := PPORollbackContext(Ref2);

  FEntityThrottle.Acquire;
  try
    Entity.Rollback(PPORoll.Tid, PPORoll.Phase, PPORoll.Opts, PPORoll.Ctxt);
  finally
    FEntityThrottle.Release;
  end;
  result := nil;
end;

procedure TMemDBDatabasePersistent.Rollback(const TId: TTransactionId; Phase: TMemDBRollbackPhase; Opts:TOptimizeSet; Ctxt: TTXLocalContext);
var
  Proxy: TMemDBEntityProxy;
  Entity: TMemDbEntity;
  i: integer;
  CtxtLocal: TXTransactionLocalContext;
  EList: TReffedList;

  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  TPORoll: TPORollbackContext;
  Parallel: boolean;
  NCache: TMemDBNodeCache;

begin
  inherited;
  CtxtLocal := Ctxt as TXTransactionLocalContext;
  //Rollbacks always occur on the entity list that has been registered for the
  //txion.
  Parallel := OptApplies(optEntitiesParallel, Opts) and not
    OptApplies(optLowMemory, Opts);

  if Parallel then
  begin
    ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);
    TPORoll.Tid := Tid;
    TPORoll.Phase := Phase;
    TPORoll.Opts := Opts;
    TPORoll.Ctxt := Ctxt;
  end;

  EList := CTxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  if Assigned(EList) then
  begin
    //Some pathalogical error cases, can end up without an entity list.
    try
      for i := 0 to Pred(EList.Count) do
      begin
        Proxy := EList.Items[i] as TMemDBEntityProxy;
        Entity := Proxy.Proxy as TMemDBEntity;
        if Parallel then
        begin
          ParallelAddHandler(RollbackParallel, Entity, @TPORoll,
            Handlers, refs1, Refs2, Excepts, Rets, PCount);
        end
        else
          Entity.Rollback(Tid, Phase, Opts, Ctxt);
      end;
      if Parallel and (PCount > 0) then
        ExecParallel(Handlers, Refs1, Refs2, Excepts, Rets, @MemDBXlateExceptions);

      if Phase = rbpDelayedRollback then
      begin
        for i := Pred(CTxtLocal.FCacheList.Count) downto 0 do
        begin
          NCache := TMemDBNodeCache(CTxtLocal.FCacheList[i]);
          CTxtLocal.FCacheList.Delete(i);
          NCache.Free;
        end;
      end;
    finally
      CtxtLocal.PutEntityList(EList);
    end;
  end;
end;


procedure TMemDBDatabasePersistent.SizeHint(const Tid: TTransactionID; var SizeHint: TDBSizeHint; Ctxt: TTXLocalContext);
var
  Proxy: TMemDBEntityProxy;
  Entity: TMemDbEntity;
  EList: TReffedList;
  i: integer;
  CtxtLocal: TXTransactionLocalContext;
begin
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  EList := CtxtLocal.GetEntityList(Low(TMDBIsolationLevel));
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      Entity.SizeHint(Tid, SizeHint);
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;

function TMemDBDatabasePersistent.AssembleEntityList: TReffedList;
var
  Proxy: TMemDBEntityProxy;
  ProxyReffed: TReffed;
  //This list assembling really is totally asynchronous and unlocked,
  //compared to entity teardown: Tx Rollback, Zombies, and API object
  //teardown can happen totally asynchronously with any other locks except
  //the entity lock.

  //Higher level synchronization then assured by comparing with Txion local
  //copies of entity lists.
begin
  result := TReffedList.Create;
  try
    FEntityLock.Acquire;
    try
      Proxy := FEntityList.FLink.Owner as TMemDBEntityProxy;
      while Assigned(Proxy) do
      begin
        ProxyReffed := Proxy.TryAddRef;
        if Assigned(ProxyReffed) then
          result.AddNoRef(ProxyReffed);
        Proxy := Proxy.FSiblings.FLink.Owner as TMemDBEntityProxy;
      end;
    finally
      FEntityLock.Release;
    end;
  except
    result.Release;
    raise;
  end;
end;

function TMemDBDatabasePersistent.EntitiesByName(const AB:TBufSelector; Name: string; PinReason: TPinReason; CTxt: TTXLocalContext; IsoOverride: boolean): TMemDBEntity;
var
  i: integer;
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  EList: TReffedList;
  SelType: TABSelType;
  EntMetaS: TMemDBStreamable;
  EntMetaItem: TMemEntityMetadataItem;
  CtxLocal: TXTransactionLocalContext;
begin
  CtxLocal := Ctxt as TXTransactionLocalContext;

  if IsoOverride then
    EList := CtxLocal.GetEntityList(Low(TMDbIsolationLevel))
  else
    EList := CtxLocal.GetEntityList(AB.TId.Iso);
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDbEntityProxy;
      Assert(Assigned(Proxy.Proxy) and (Proxy.Proxy is TMemDbEntity));
      Entity := Proxy.Proxy as TMemDbEntity;
      case AB.SelType of
        abCurrent: EntMetaS := Entity.Metadata.PinCurrent(AB.Tid, PinReason);
        abNext: EntMetaS := Entity.Metadata.GetNext(AB.Tid);
        abLatest: EntMetaS := Entity.Metadata.GetPinLatest(AB.Tid, SelType, PinReason);
      else
        Assert(false);
        EntMetaS := nil;
      end;
      if NotAssignedOrSentinel(EntMetaS) then
        continue;
      EntMetaItem := EntMetaS as TMemEntityMetadataItem;
      if EntMetaItem.EntityName = Name then
      begin
        result := Entity;
        Proxy.AddRef;
        exit;
      end;
    end;
    result := nil;
  finally
    CtxLocal.PutEntityList(EList);
  end;
end;

constructor TMemDBDatabasePersistent.Create;
begin
  inherited;
  FInterfaced := TMemDBAPIInterfacedObject.Create;
  FInterfaced.FTransactedAPIObjectRequest := HandleTransactedObjRequest;
  FInterfaced.FGlobalAPIOBjectRequest := HandleGlobalObjRequest;
  //Don't hook AddRef / Release here, database always here until freed.
  FInterfaced.FParent := self;
  FEntityLock := TCriticalSection.Create;
  FCommitLock := TCriticalSection.Create;
  FMetaIndexLock := TCriticalSection.Create;
  DLItemInitList(@FEntityList);
  FPolicies := DefaultOptimizePolicies; //TODO - Configurability here.
  FEntityThrottle := TSemaphore.Create(nil, FPolicies.MaxParallel, High(integer), '', false);
  FIndexThrottle := TSemaphore.Create(nil, FPolicies.MaxParallel, High(integer), '', false);
end;

{
procedure ParallelInit(
  var Handlers: TParallelHandlers;
  var Refs1: TPHRefs;
  var Refs2: TPHRefs;
  var Excepts: TPHExcepts;
  var Rets: TPHRefs;
  var PCount: integer);
begin
}

function TMemDBDatabasePersistent.DBFastTeardown(Ref1, Ref2: pointer):pointer;
var
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
begin
  FEntityThrottle.Acquire;
  try
    Proxy := TObject(Ref1) as TMemDBEntityProxy;
    Entity := Proxy.Proxy as TMemDBEntity;
    Entity.FastTeardown := true;
    while Proxy.TryRelease do ;
  finally
    FEntityThrottle.Release;
  end;
  result := nil;
end;

destructor TMemDBDatabasePersistent.Destroy;
var
  EntityList: TReffedList;
  i: integer;
  Proxy: TMemDBEntityProxy;
  EntSnapshot: TReffedList;
  EntRegistered: TReffedList;
{$IFDEF CHECK_TEARDOWN_REFS}
  PseudoTid: TTransactionId;
  Entity: TMemDbEntity;
  NullStream: TNullStream;
  FKs, Del: boolean;
  Ctxt: TXTransactionLocalContext;
{$ENDIF}
  Handlers: TParallelHandlers;
  Refs1: TPHRefs;
  Refs2: TPHRefs;
  Excepts: TPHExcepts;
  Rets: TPHRefs;
  PCount: integer;
  Compat: TMemDBCompatOptions;
begin
  Compat.SQLHandleNulls := true;

  ParallelInit(Handlers, Refs1, Refs2, Excepts, Rets, PCount);

  EntSnapshot := nil;
  EntRegistered := nil;
{$IFDEF CHECK_TEARDOWN_REFS}
  NullStream := TNullStream.Create;
  Ctxt := TXTransactionLocalContext.Create;
  Ctxt.SetPtrs(@EntSnapshot, @EntRegistered);
  try
    for FKs := True downto False do
    begin
{$IFDEF DBG_UNDER_COMMIT_LOCK}
      Inc(DbgUnderCommitLock); //Serialised, no commit lock needed.
{$ENDIF}
      try
        PseudoTid := TTransactionId.NewTransactionId(ilSerialisable);
        EntSnapshot.Release;
        EntSnapShot := nil;
        EntRegistered.Release;
        EntRegistered := nil;

        StartTransaction(PseudoTid, Ctxt);
        //Destructor, raw entity list OK.
        EntityList := AssembleEntityList;
        try
          for i := 0 to Pred(EntityList.Count) do
          begin
            Proxy := EntityList.Items[i] as TMemDBEntityProxy;
            Entity := Proxy.Proxy as TMemDBEntity;
            if FKs then begin
              Del := Entity is TMemDBForeignKeyPersistent
            end else begin
              Del := Entity is TMemDBTablePersistent;
            end;
            if Del then
              Entity.Metadata.Delete(PseudoTid);
              //Should clear all pins and refs, assuming no oustanding txions.
          end;
        finally
          EntityList.Release;
        end;
        Prepare(PseudoTid, CleardownOptSet, false, Compat, Ctxt);
        ToJournal(PseudoTid, NullStream, Compat, Ctxt);
        PreCommit(PseudoTid, pcpEntitySet, CleardownOptSet, Compat, Ctxt);
        PreCommit(PseudoTid, pcpTables, CleardownOptSet, Compat, Ctxt);
        PreCommit(PseudoTid, pcpFKeys, CleardownOptSet, Compat, Ctxt);
        Commit(PseudoTid, ccpData, CleardownOptSet, Ctxt);
        Commit(PseudoTid, ccpMetaIndex, [], Ctxt);
        Commit(PseudoTid, ccpCleardown, CleardownOptSet, Ctxt);
      finally
{$IFDEF DBG_UNDER_COMMIT_LOCK}
        Assert(DbgUnderCommitLock > 0);
        Dec(DbgUnderCommitLock);
{$ENDIF}
      end;
    end;
  finally
    NullStream.Free;
    Ctxt.Free;
    EntSnapshot.Release;
    EntRegistered.Release;
  end;
{$ELSE}
  //No fast teardown in failed ctor case.
  if FFastTeardown then
  begin
    //When everything in working set, does little except hammer the mem manager locks.
    //when everything *not* in working set, and a decent SSD, we get a performance
    //speedup from multiple threads issuing page faults in parallel.

    //TODO - Exception handling cases needs to be considered here.
    //Will not run this path if we've had an out of memory exception.

    EntityList := AssembleEntityList;
    try
      for i := 0 to Pred(EntityList.Count) do
      begin
        Assert(Assigned(EntityList.Items[i]));
        Proxy := EntityList.Items[i] as TMemDBEntityProxy;
        ParallelAddHandler(DBFastTeardown, Proxy, nil,
          Handlers, Refs1, Refs2, Excepts, Rets, PCount);
        EntityList.Items[i] := nil;
      end;
      if PCount > 0 then
        ExecParallel(Handlers, Refs1, Refs2, Excepts, Rets, @MemDBRecordAndSwallowExceptions);
    except
      for i := 0 to Pred(EntityList.Count) do
      begin
        if not Assigned(EntityList.Items[i]) then
        begin
          Assert(i < Length(Refs1));
          Proxy := Refs1[i];
          EntityList.Items[i] := Proxy;
        end;
      end;
    end;
    //Might actually release the whole thing...
    EntityList.Release;
  end
  else
  begin
    //Destructor, raw entity list OK.
    EntityList := AssembleEntityList;
    try
      for i := 0 to Pred(EntityList.Count) do
      begin
        Proxy := EntityList.Items[i] as TMemDBEntityProxy;
        //Refcount should be 1 (has metadata),
        //expect no client code running.
        while Proxy.TryRelease do ;
        EntityList.Items[i] := nil;
      end;
    finally
      EntityList.Release;
    end;
  end;
{$ENDIF}
  Assert(DlItemIsEmpty(@FEntityList));
  FInterfaced.Free;
  FEntityLock.Free;
  FCommitLock.Free;
  FMetaIndexLock.Free;
  FEntityThrottle.Free;
  FIndexThrottle.Free;
  inherited;
  for i := 0 to Pred(Length(Excepts)) do
    if Assigned(Excepts[i].EClass) then
    begin
      MemDBGeneralXlateExceptions(Excepts[i].EClass, Excepts[i].EMsg);
      ParalleliserForwardCommonExceptions(Excepts[i].EClass, Excepts[i].EMsg);
    end;
end;

function TMemDBDatabasePersistent.HandleTransactedObjRequest(Transaction: TObject; ID: TMemDBAPIId): TMemDBTransactedAPI;
begin
  case ID of
    APIInternalCommitRollback: result := TMemAPIDatabaseInternal.Create;
  else
    result := nil;
  end;
end;

function TMemDBDatabasePersistent.HandleGlobalObjRequest(Session: TObject; ID: TMemDBAPIId): TMemDBGlobalAPI;
begin
  result := nil;
end;

function TMemDBDatabasePersistent.HandleAPITableRename(const Tid: TTransactionId; Ctxt: TTXLocalContext;  OldName, NewName: string): boolean;
var
  i: integer;
  EList: TReffedList;
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  CtxtLocal: TXTransactionLocalContext;
begin
  result := false;
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  EList := CtxtLocal.GetEntityList(Tid.Iso);
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      if Entity is TMemDBForeignKeyPersistent then
        result := (Entity as TMemDBForeignKeyPersistent)
          .HandleAPITableRename(Tid, OldName, NewName) or result;
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;

procedure TMemDBDatabasePersistent.CheckAPITableDelete(const Tid: TTransactionId; Ctxt: TTXLocalContext; TableName: string);
var
  i: integer;
  EList: TReffedList;
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  CtxtLocal: TXTransactionLocalContext;
begin
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  EList := CtxtLocal.GetEntityList(Tid.Iso);
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      if Entity is TMemDBForeignKeyPersistent then
        (Entity as TMemDBForeignKeyPersistent)
        .CheckAPITableDelete(Tid, TableName);
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;

function TMemDBDatabasePersistent.HandleAPIIndexRename(const Tid: TTransactionId; Ctxt: TTXLocalContext; IsoDeterminedTableName, OldName, NewName: string): boolean;
var
  i: integer;
  EList: TReffedList;
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  CtxtLocal: TXTransactionLocalContext;
begin
  result := false;
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  EList := CtxtLocal.GetEntityList(Tid.Iso);
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      if Entity is TMemDBForeignKeyPersistent then
        result := (Entity as TMemDBForeignKeyPersistent)
        .HandleAPIIndexRename(Tid, IsoDeterminedTableName, OldName, NewName) or result;
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;


procedure TMemDBDatabasePersistent.CheckAPIIndexDelete(const Tid: TTransactionId; Ctxt: TTXLocalContext; IsoDeterminedTableName, IndexName: string);
var
  i: integer;
  EList: TReffedList;
  Proxy: TMemDBEntityProxy;
  Entity: TMemDBEntity;
  CtxtLocal: TXTransactionLocalContext;
begin
  CtxtLocal := Ctxt as TXTransactionLocalContext;

  EList := CtxtLocal.GetEntityList(Tid.Iso);
  try
    for i := 0 to Pred(EList.Count) do
    begin
      Proxy := EList.Items[i] as TMemDBEntityProxy;
      Entity := Proxy.Proxy as TMemDBEntity;
      if Entity is TMemDBForeignKeyPersistent then
        (Entity as TMemDBForeignKeyPersistent)
        .CheckAPIIndexDelete(Tid, IsoDeterminedTableName, IndexName);
    end;
  finally
    CtxtLocal.PutEntityList(EList);
  end;
end;


{ TMemDblBufListHelper}

procedure TMemDblBufListHelper.SetABList(const AB: TAbSelType; New: TMemStreamableList);
begin
  case AB of
    abCurrent:
    begin
      FCurrentList.Release;
      FCurrentList := New.AddRef as TMemStreamableList;
    end;
    abNext:
    begin
      FNextList.Release;
      FNextList := New.AddRef as TMemStreamableList;
    end;
  else
    raise EMemDBInternalException.Create(S_BAD_AB_SELECTOR);
  end;
end;

function TMemDblBufListHelper.GetABList(const AB: TABSelType): TMemStreamableList;
begin
  case AB of
    abCurrent: result := FCurrentList;
    abNext: result := FNextList;
    abLatest:
    begin
      if Assigned(FNextList) then
        result := FNextList
      else
        result := FCurrentList;
    end;
  else
    raise EMemDBInternalException.Create(S_BAD_AB_SELECTOR);
  end;
end;

procedure TMemDblBufListHelper.Changing;
begin
  if Assigned(FOnChangeRequest) then
    FOnChangeRequest(Self);
end;

function TMemDblBufListHelper.GetNonDeletedCount: integer;
var
  RList: TMemStreamableList;
  Item: TMemDBStreamable;
  i: integer;
begin
  RList := List[abLatest];
  result := 0;
  if Assigned(RList) then
  begin
    for i := 0 to Pred(RList.Count) do
    begin
      Item := RList.Items[i];
      Assert(Assigned(Item));
      if not (Item is TMemDeleteSentinel) then
        Inc(result);
    end;
  end;
end;

function TMemDblBufListHelper.GetNonDeletedItem(Idx: integer): TMemDBStreamable;
var
  RList: TMemStreamableList;
  j: integer;
begin
  Assert(Idx >= 0);
  RList := List[abLatest];
  Assert(Assigned(RList));
  j := NdIndexToRawIndex(Idx);
  result := RList.Items[j];
  Assert(not (result is TMemDeleteSentinel));
end;

function TMemDblBufListHelper.GetCount: integer;
var
  RList: TMemStreamableList;
begin
  result := 0;
  RList := List[abLatest];
  if Assigned(RList) then
    result := RList.Count;
end;

function TMemDblBufListHelper.GetItem(Idx: integer): TMemDBStreamable;
var
  RList: TMemStreamableList;
begin
  RList := List[abLatest];
  Assert(Assigned(RList));
  result := RList.Items[Idx];
end;

function TMemDblBufListHelper.ModifyInternal(Index: integer; var OldObj: boolean): TMemDBStreamable;
begin
  Changing;
  OldObj := Assigned(FCurrentList) and (Index < FCurrentList.Count);
  result := FNextList.Items[Index];
  Assert(not (result is TMemDeleteSentinel));
end;

function TMemDblBufListHelper.AddInternalNoRef(New: TMemDBStreamable; var OldObj: boolean; Index: integer = -1): integer; //returns raw index, takkes object.
var
  Item: TMemDBStreamable;
begin
  Changing;
  Assert(Assigned(New));
  Assert(not (New is TMemDeleteSentinel));
  if Index < 0 then
    result := FNextList.AddNoRef(New)
  else
  begin
    //Re-added old item.
    Item := FNextList.Items[Index];
    Assert(Item is TMemDeleteSentinel);
    Item.Release;
    FNextList.Items[Index] := New;
    result := Index;
  end;
end;

procedure TMemDblBufListHelper.DeleteInternal(Index: integer; var OldObj: boolean);
var
  OldCount, NewCount: integer;
  Item: TMemDBStreamable;
begin
  Changing;
  if Assigned(FCurrentList) then
    OldCount := FCurrentList.Count
  else
    OldCount := 0;
  Assert(Assigned(FNextList));
  NewCount := FNextList.Count;
  Assert(NewCount >= OldCount);
  Item := FNextList.Items[Index];
  Item.Release;
  if Index < OldCount then
  begin
    //Replace with a delete sentinel.
    Item := TMemDeleteSentinel.Create;
    FNextList.Items[Index] := Item;
    OldObj := true;
  end
  else
  begin
    //Remove list entry.
    FNextList.Items[Index] := nil;
    FNextList.Pack;
    OldObj := false;
  end;
end;

function TMemDblBufListHelper.Modify(Index: integer): TMemDBStreamable;
var
  OldObj: boolean;
begin
  result := ModifyInternal(Index, OldObj);
end;

procedure TMemDblBufListHelper.Delete(Index: integer);
var
  OldObj: boolean;
begin
  DeleteInternal(Index, OldObj);
end;

function TMemDblBufListHelper.AddNoRef(New: TMemDBStreamable; Index: integer = -1): integer;
var
  OldObj: boolean;
begin
  result := AddInternalNoRef(New, OldObj, Index);
end;

function TMemDblBufListHelper.ModifyND(Index: integer): TMemDBStreamable;
begin
  result := Modify(NdIndexToRawIndex(Index));
end;

function TMemDblBufListHelper.AddNDNoRef(New: TMemDBStreamable; Index: integer = -1): integer;
begin
  Assert(Index < 0);
  result := RawIndexToNdIndex(AddNoRef(New, Index));
end;

procedure TMemDblBufListHelper.DeleteND(Index: integer);
begin
  Delete(NdIndexToRawIndex(Index));
end;

procedure TMemDblBufListHelper.GetChildValidPtrs(Idx: integer; var Current: TMemDBStreamable; var Next: TMemDBStreamable);
var
  CCount, NCount: integer;
begin
  CCount := 0;
  NCount := 0;
  Current := nil;
  Next := nil;
  if Assigned(FCurrentList) then
    CCount := FCurrentList.Count;
  if Assigned(FNextList) then
    NCount := FNextList.Count;
  //NCount can be less than CCount if all old, but is zero.
  //CCount can be less than NCount if all new.
  Assert((NCount >= CCount) or (NCount = 0));
  if Idx < NCount then
    Next := FNextList.Items[Idx];
  if Idx < CCount then
    Current := FCurrentList.Items[Idx];
  //Check the ordering of our arrays is correct.
  Assert(Assigned(Current) = (Idx < CCount));
  if Assigned(Current) then
    Assert(not (Current is TMemDeleteSentinel));
  Assert(Assigned(Next) = (Idx < Ncount));
  if Assigned(Next) and (Next is TMemDeleteSentinel) then
    Assert(Idx < CCount);
end;

function TMemDblBufListHelper.GetChildAdded(Idx: integer): boolean;
var
  Current, Next: TMemDBStreamable;
begin
  GetChildValidPtrs(Idx, Current, Next);
  result := NotAssignedOrSentinel(Current) and AssignedNotSentinel(Next);
end;

function TMemDblBufListHelper.GetChildModified(Idx: integer): boolean;
var
  Current, Next: TMemDBStreamable;
begin
  GetChildValidPtrs(Idx, Current, Next);
  result := AssignedNotSentinel(Current) and AssignedNotSentinel(Next);
end;

function TMemDblBufListHelper.GetChildDeleted(Idx: integer): boolean;
var
  Current, Next: TMemDBStreamable;
begin
  GetChildValidPtrs(Idx, Current, Next);
  result := AssignedNotSentinel(Current)
    and (Assigned(Next) and (Next is TMemDeleteSentinel));
end;

function TMemDblBufListHelper.GetChildNull(Idx: integer): boolean;
var
  Current, Next: TMemDBStreamable;
begin
  GetChildValidPtrs(Idx, Current, Next);
  result := NotAssignedOrSentinel(Current)
    and NotAssignedOrSentinel(Next);
  Assert(not (Current is TMemDeleteSentinel));
end;

//Can be called with index off the end of the list.
function TMemDblBufListHelper.RawIndexToNdIndex(Index: integer): integer;
var
  I, MaxI: integer;
  RList: TMemStreamableList;
begin
  RList := List[abLatest];
  Assert(Assigned(RList));
  result := Index;
  MaxI := Index;
  if RList.Count < MaxI then
    MaxI := RList.Count;

  Assert((Index >= RList.Count) or (not (RList.Items[Index] is TMemDeleteSentinel)));
  for I := 0 to Pred(MaxI) do
    if RList.Items[i] is TMemDeleteSentinel then
      Dec(result);
end;

function TMemDblBufListHelper.NdIndexToRawIndex(NdIndex: integer): integer;
var
  I: integer;
  RList: TMemStreamableList;
begin
  RList := List[abLatest];
  Assert(Assigned(RList));
  result := 0;
  I := Pred(0);
  while result < RList.Count do
  begin
    if not (RList.Items[result] is TMemDeleteSentinel) then
    begin
      Inc(I);
      if I = NdIndex then
      begin
        Assert(RawIndexToNdIndex(result) = NDIndex);
        exit;
      end;
    end;
    Inc(Result);
  end;
  //Given an index off the list!
  //However, can extrapolate!
  Inc(I); // Now count of nondeleted.
  result := NdIndex + RList.Count - I;
  Assert(RawIndexToNdIndex(result) = NDIndex);
end;

procedure TMemDblBufListHelper.ClearLists;
begin
  List[abCurrent] := nil;
  List[abNext] := nil;
end;

destructor TMemDblBufListHelper.Destroy;
begin
  ClearLists;
  FOnChangeRequest := nil;
  inherited;
end;

initialization
  Assert(@MemDBXlateExceptions = @MemDBXlateExceptions[0]);
  Assert(@MemDBRecordAndSwallowExceptions = @MemDBRecordAndSwallowExceptions[0]);
end.
