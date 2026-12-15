unit MemDB2Misc;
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
  Misc helper functions and definitions.
}

interface

uses
  SysUtils, Classes, BufferedFileStream, IndexedStore
{$IFDEF USE_TRACKABLES}
  , Trackables
{$ENDIF}
  , Parallelizer, RWWLock
  ;


type
  //Exceptions, modes, indexing.

  //General errors, should not see: DB failed load, corrupted data,
  //general badness.
  EMemDBException = class(Exception);
  //Internal errors, definitely should not see, almost definitely a code bug.
  EMemDBInternalException = class(EMemDBException);
  //Index and foreign key constraints violated, could see if you write bad
  //data in, or concurrent conflict, and should handle.
  EMemDBConsistencyException = class(EMemDBException);
  //API's invoked with bad parameters / wrong modes etc.
  EMemDBAPIException = class(EMemDBException);
  //Race condition detected. If running read/write/shared txion modes, then
  //aborts are expected/possible: retry. (at read-shared or  write-exclusive?).
  //If not running txions in parallel, then possibly a bug.
  EMemDBConcurrencyException = class(EMemDBException);
  //N.B. If you add to this exception list, then
  //please update MemDBXLateExceptions

  TMDBAccessMode = (amReadShared,
           amReadRWShare,
           amWriteRWShare,
           amWriteExclusive);
  TMDBAccessModeStrings = array[TMDBAccessMode] of string;


const
  //Slightly old read-write modes, now deprecated.
  amReadWriteShared = amWriteRWShare deprecated;
  //Very old read-write modes, now deprecated.
  amRead = amReadShared deprecated;
  amReadWrite = amWriteExclusive deprecated;

type
  TMDBSyncMode = (amLazyWrite, amFlushBuffers);
  TMemDBJournalType = (jtV2);

  //Mapping to SQL standard isolations
  TMDBIsolationLevel = (ilReadComitted, ilReadRepeatable, ilSnapshot, ilSerialisable);

const
  //Old isolation values, now deprecated.
  ilCommittedRead = ilReadRepeatable deprecated;
  ilDirtyRead = ilReadRepeatable deprecated;

type
  TMDBFieldType = (ftInteger, ftCardinal, ftInt64, ftUint64,
                   ftUnicodeString, ftDouble, ftBlob, ftGuid);
  TMDBFieldTypeSet = set of TMDBFieldType;

  TMDBIndexAttr = (iaUnique, iaNotZero, iaNotNull);
const
  iaNotEmpty = iaNotZero deprecated;

type
  TMDBIndexAttrs = set of TMDBIndexAttr;
  TMDBFieldNames = array of string;

  TMDBChangeType = (mctNone, mctAdd, mctChange, mctDelete);

  TMemAPIPosition = (ptFirst, ptLast, ptNext, ptPrevious, ptInvalid);

  TABSelType = (abCurrent, abNext, abLatest);

  TTransactionID = record
    G: TGuid;
    Iso: TMDBIsolationLevel;
    class operator Equal(const Left, Right: TTransactionID): Boolean;
    class operator NotEqual(const Left, Right: TTransactionID): Boolean;
    class function Empty: TTransactionID; static;
    class function NewTransactionID(Iso: TMDBIsolationLevel): TTransactionID; static;
  end;

  TBufSelector = record
    TId: TTransactionId;
    SelType: TABSelType;
    class operator Equal(const Left, Right: TBufSelector): Boolean;
    class operator NotEqual(const Left, Right: TBufSelector): Boolean;
  end;

  TTempStorageMode = (tsmMemory, tsmDisk);

  //The actual data records for cells.
  TMemDbFieldDataRec = record
    sVal: string; //Unfortunately no long strings in variant record parts.
    Null: boolean;
  case FieldType: TMDBFieldType of
    ftUnicodeString: (); //Nothing.
    ftInteger: (i32Val: integer);
    ftCardinal: (u32Val: cardinal);
    ftInt64: (i64Val: int64);
    ftUint64: (u64Val: uint64);
    ftDouble: (dVal: double);
    ftBlob: (size: UInt64; Data: Pointer);
    ftGuid: (gVal: TGUID);
  end;

  TMemDbFieldDataRecs = array of TMemDbFieldDataRec;

  TFieldOffset = integer;
  TFieldOffsets = array of TFieldOffset;
  PFieldOffset = ^TFieldOffset;

  TFieldOffsetsFast = record
    PtrFirst: PFieldOffset;
    Count: integer;
  end;

  function DataRecsSame(const S, O: TMemDBFieldDataRec): boolean;
  function CopyFieldNames(const S: TMDBFieldNames): TMDBFieldNames;
  function FieldNamesSame(const A, B: TMDBFieldNames): boolean;
  //NB. Does not copy blob data, intended for ephermeral copies (e.g. search vals)
  //only.
  function CopyDataRecs(const A:TMemDbFieldDataRecs): TMemDbFieldDataRecs;

  //Assumes pointing at un-init memory,
  //appart from sVal's automatically uStrClr
  procedure ClearUninitRec(var R: TMemDBFieldDataRec);
  //Assumes pointing at previousy init/used memory.
  procedure ClearUsedRec(var R: TMemDBFieldDataRec);


  function CopyFieldOffsets(A: TFieldOffsets): TFieldOffsets;

  function DBAccessModeToLockReason(Am: TMDBAccessMode): TRWWLockReason;

  function MakeCurrentBufSelector(const Tid: TTransactionId): TBufSelector;
  function MakeNextBufSelector(const Tid: TTransactionId): TBufSelector;
  function MakeLatestBufSelector(const Tid: TTransactionId): TBufSelector;
type
  //API object numbering.
  TMemDBAPIID = (APIInternalCommitRollback,
                 APIDatabase,
                 APITableMetadata,
                 APITableData,
                 APIForeignKey,
                 APISQL,
                 APITablePtrAccess);

  TMDBIsoStrings = array[TMDBIsolationLevel] of string;
  TMDBABSelTypeStrings = array[TABSelType] of string;
  TMemAPIPositionStrings = array[TMemAPIPosition] of string;

  TMemDBTempCachedFileStream = class(TWriteCachedFileStream)
  private
    FFileName: string;
{$IFDEF USE_TRACKABLES}
    FProxy: TTrackProxy;
{$ENDIF}
  public
    constructor Create(const FileName: string);
    destructor Destroy; override;
    property FileName:string read FFileName;
  end;

  TMemDBTempFileStream = class(TFileStream)
  private
    FFileName: string;
{$IFDEF USE_TRACKABLES}
    FProxy: TTrackProxy;
{$ENDIF}
  public
    constructor Create(const FileName: string);
    destructor Destroy; override;
    property FileName:string read FFileName;
  end;

  TMemDBPhase = (mdbNull, mdbInit, mdbInitCheckpoint,
    mdbRunning, mdbRunningError,
    mdbClosingWaitClients, mdbClosingWaitClientsError,
    mdbClosingWaitPersist, mdbClosed, mdbClosedError);

  TOptimization = (
    optEntitiesParallel,
    optIndexBuildParallel,
    optIndexEvolveParallel,
    optGuaranteedSerial,
    //Datastructures absolutley guaranteed single threaded.
    optCommitOnlySerial,
    //Datastructures guaranteed *commit serial*, i.e.
    //no row or entity changes comitted, but entitiy or row creation
    //and hence insertion into entity / master row lists might still happen.
    optLowMemory
    //When rollbacks can't alloc.
  );

const
  MaxOptByPolicy = optIndexEvolveParallel;
type

  TOptimizeSet = set of TOptimization;

  TOptimizePolicyType = (optSpecify, optContext, optTxionSize);

  TOptimizePolicy = record
  case PolicyType: TOptimizePolicyType of
    optSpecify: ( Enabled: boolean);
    optContext: ( EnabledReplayFirst: boolean;
                  EnabledReplayNext: boolean;
                  EnabledUserOps: boolean; );
    optTxionSize: ( EnabledRowChangeCount: integer;
                    EnabledFKRowsTotal: integer;
                    EnabledTxionBufSize: Int64;
                  );
  end;
  POptimizePolicy = ^TOptimizePolicy;

  TOptimizePolicies = record
    P: array [Low(TOptimization).. MaxOptByPolicy] of TOptimizePolicy;
    MaxParallel: integer;
  end;

  { See SQL92Grammar.y / SQL92Grammar.pas for a more detailed
    explanation of these error options.
    Defaults specified are more lenient than might be acceptable
    for a production system. }
  TMemDBSQLErrorOption = (
    //Ignored at parse.
    seoErrorNatCharAsUtf8,
    seoErrorIgnoredCharSetSpecification,
    seoErrorIgnoredCharSetDefinition,
    seoErrorIgnoredCharSetCreation,
    seoErrorIgnoredCharSetDrop,
    seoErrorIgnoredTimeZoneInLiteral,
    seoErrorRepresentCharsAsStrings,
    seoErrorRepresentBitsAsStrings,
    seoErrorIgnoredCharLengthDecl,
    seoErrorIgnoredIntPrecision,
    seoErrorIgnoredFPPrecision,
    seoErrorIgnoredTimestampPrecision,
    seoErrorIgnoredTimePrecision,
    seoErrorIgnoredDateTimePrecision,
    seoErrorIgnoredLeadFieldPrecision,
    seoErrorIgnoredFracSecondsPrecision,
    seoErrorIgnoredArbitraryCheckConstraint,
    seoErrorIgnoredAssertionDefinition
    //Ignored during exec.
  );

  TMemDBSQLErrorOptionSet = set of TMemDBSqlErrorOption;

  TMemDBCompatOptions = record
    SQLHandleNulls: boolean;
    SQLErrorOptions: TMemDBSQLErrorOptionSet;
  end;

  TMemDBStartOptions = record
    RootLocation: string;
    JournalType: TMemDBJournalType;
    DefaultStorageMode: TTempStorageMode;
    AsyncLoad: boolean;
    AutoInitialCheckpoint: boolean;
    Compat: TMemDBCompatOptions;
  end;

  TMemDBJournalReplayDetails = record
    Initial: boolean;
    Compat: TMemDBCompatOptions;
  end;

const
  TMemDBPhaseStrings: array[TMemDBPhase] of string =
    ('Null',
    'Initialising',
    'Initialising (first checkpoint)',
    'Running',
    'Running (error)',
    'Closing (WaitClients)',
    'Closing (WaitClients)(error)',
    'Closing (WaitPersist)',
    'Closed',
    'Closed (Error)');

  ONE_K = 1024;
  THIRTY_TWO_K = 32 * ONE_K;
{$IFOPT C+}
  PARALLEL_COMMIT_ROW_COUNT = THIRTY_TWO_K;
{$ELSE}
  PARALLEL_COMMIT_ROW_COUNT = ONE_K;
{$ENDIF}
  TWO_FIFTY_SIX_K = 256 * ONE_K;
  ONE_MEG = ONE_K * ONE_K;
  ONE_TWO_EIGHT_MEG = 128 * ONE_MEG;
  FILE_CACHE_SIZE = ONE_MEG;
  JOURNAL_PENDING_BYTES_LIMIT = ONE_TWO_EIGHT_MEG;

  SMALL_NODE_PIN_CACHE_SIZE = 64; //Longest possible path + rebalances

  S_API_NOT_IMPLEMENTED = 'API not yet implemented.';

  IndexableFieldTypes: TMDBFieldTypeSet = [ftInteger,
                                           ftCardinal,
                                           ftInt64,
                                           ftUint64,
                                           ftUnicodeString,
                                           ftDouble,
                                           ftGuid,
                                           ftBlob];
  MDBIsoStrings: TMDBIsoStrings = ('ilReadComitted', 'ilReadRepeatable', 'ilSnapshot', 'ilSerialisable');
  MDBABStrings: TMDBABSelTypeStrings = ('abCurrent', 'abNext', 'abLatest');

  MemAPIPositionStrings:TMemAPIPositionStrings
    = ('ptFirst', 'ptLast', 'ptNext', 'ptPrevious', 'ptInvalid');

  MDBAccessModeStrings: TMDBAccessModeStrings =
          ('amReadShared',
           'amReadRWShare',
           'amWriteRWShare',
           'amWriteExclusive');

var
  AllIndexAttrs, V4IndexAttrs: TMDBIndexAttrs;
  MemDBXlateExceptions: array [0..1] of TExceptionHandlerChain;
  MemDBRecordAndSwallowExceptions: array [0..1] of TExceptionHandlerChain;

procedure AppendTrailingDirSlash(var Path: string);

function CompareGuids(const OtherGuid, OwnGuid: TGUID): integer;

procedure MemDBGeneralXlateExceptions(EClass: SysUtils.ExceptClass;
                              EMsg: string);

function OptionalSQLErrorString(ErrType: TMemDBSQLErrorOption): string;

//Optimization helper functions.
type
  TDBSizeHint = record
    ChangedRows, IndexBuildRows, TotalRows: Int64;
    TotalIndexes: integer;
    FKAdd: boolean;
    ShouldUpdateLayout: boolean;
  end;

function OptApplies(Opt: TOptimization; Opts: TOptimizeSet): boolean;

function MakeOptimizationSet(const Policies: TOptimizePolicies;
                             InitFirstTrans, InitNextTrans, UserOp: boolean;
                             DBSizeHint: TDBSizeHint;
                             TxionSizeEstimate: int64;
                             Mode:TMDBAccessMode;
                             LowMemory: boolean): TOptimizeSet;

function CleardownOptSet: TOptimizeSet;

function NoOptimizePolicies: TOptimizePolicies;
function DefaultOptimizePolicies: TOptimizePolicies;

function DefaultStartupOpts: TMemDBStartOptions;

{$IFDEF DBG_UNDER_COMMIT_LOCK}
var
  //Commit lock is recursive: this is a nesting count, not a flag.
  //Only modified whilst holding the commit lock.
  DbgUnderCommitLock: integer;
{$ENDIF}

implementation

uses
{$IF Defined(MSWINDOWS)}
  Windows,
{$ENDIF}
  MemDB2Indexing, PatchFreeMem;

{ Misc functions - Optimizations }

function OptApplies(Opt: TOptimization; Opts: TOptimizeSet): boolean;
begin
  result := Opt in Opts;
end;

function MakeOptimizationSet(const Policies: TOptimizePolicies;
                             InitFirstTrans, InitNextTrans, UserOp: boolean;
                             DBSizeHint: TDBSizeHint;
                             TxionSizeEstimate: int64;
                             Mode:TMDBAccessMode;
                             LowMemory: boolean): TOptimizeSet;
var
  Opt: TOptimization;
  Policy: POptimizePolicy;
  DoOpt: boolean;
begin
  result := [];
  for Opt := Low(Opt) to MaxOptByPolicy do
  begin
   Policy := @Policies.P[Opt];
   case Policy.PolicyType of
    optSpecify: DoOpt := Policy.Enabled;
    optContext: DoOpt := (Policy.EnabledReplayFirst and InitFirstTrans) or
                         (Policy.EnabledReplayNext and InitNextTrans) or
                         (Policy.EnabledUserOps and UserOp);
    optTxionSize: DoOpt := (DBSizeHint.ChangedRows + DBSizeHint.IndexBuildRows
                              > Policy.EnabledRowChangeCount) or
                           (TxionSizeEstimate > Policy.EnabledTxionBufSize) or
                           (DBSizeHint.FKAdd and (DBSizeHint.TotalRows > Policy.EnabledFKRowsTotal));
   else
     Assert(false);
     DoOpt := false;
   end;
   if DoOpt then
    Include(result, Opt);
  end;
  if InitFirstTrans or InitNextTrans then
    result:= result + [optGuaranteedSerial, optCommitOnlySerial]
  else if (Mode = amWriteExclusive) then
    Include(result, optCommitOnlySerial);
  if LowMemory then
    Include(result, optLowMemory);
end;

function EmptyOptimizeSet: TOptimizeSet;
begin
  result := [];
end;

function CleardownOptSet: TOptimizeSet;
begin
  result := [optEntitiesParallel];
end;

function NoOptimizePolicies: TOptimizePolicies;
var
  Opt: TOptimization;
begin
  for Opt := Low(Opt) to High(Opt) do
  begin
    result.P[Opt].PolicyType := optSpecify;
    result.P[Opt].Enabled := false;
  end;
  result.MaxParallel := 1;
end;

function DefaultOptimizePolicies: TOptimizePolicies;
{$IF Defined(MSWINDOWS)}
var
  SysInfo: TSystemInfo;
{$ENDIF}
begin
  with result.P[TOptimization.optEntitiesParallel] do
  begin
    PolicyType := optTxionSize;
    EnabledRowChangeCount := PARALLEL_COMMIT_ROW_COUNT;
    EnabledTxionBufSize := TWO_FIFTY_SIX_K;
    EnabledFKRowsTotal := TWO_FIFTY_SIX_K;
  end;
  with result.P[TOptimization.optIndexBuildParallel] do
  begin
    PolicyType := optSpecify;
    Enabled := true;
  end;
  with result.P[TOptimization.optIndexEvolveParallel] do
  begin
    PolicyType := optTxionSize;
    EnabledRowChangeCount := PARALLEL_COMMIT_ROW_COUNT;
    EnabledTxionBufSize := TWO_FIFTY_SIX_K;
    EnabledFKRowsTotal := TWO_FIFTY_SIX_K;
  end;
{$IF Defined(MSWINDOWS)}
  GetSystemInfo(SysInfo);
  result.MaxParallel := SysInfo.dwNumberOfProcessors;
{$ELSE}
  //TODO - find out how to determine # of CPU's on an appropriate platform.
  result.MaxParallel := 8;
{$ENDIF}
  if result.MaxParallel < 1 then
  begin
    Assert(false);
    result.MaxParallel := 1;
  end;
end;

function DefaultStartupOpts: TMemDBStartOptions;
begin
  FillChar(result, sizeof(result), 0);
  with result do
  begin
    RootLocation := '';
    JournalType := jtV2;
    DefaultStorageMode := tsmMemory;
    AsyncLoad := false;
    AutoInitialCheckpoint := true;
    //Unless otherwise specified, assume the user app is dumb, and doesn't
    //know fields can be NULL.
    Compat.SQLHandleNulls := false;

    Compat.SQLErrorOptions := [
    //seoErrorNatCharAsUtf8,
    //seoErrorIgnoredCharSetSpecification,
    //seoErrorIgnoredCharSetDefinition,
    //seoErrorIgnoredCharSetCreation,
    //seoErrorIgnoredCharSetDrop,
    seoErrorIgnoredTimeZoneInLiteral,
    //seoErrorRepresentCharsAsStrings,
    //seoErrorRepresentBitsAsStrings,
    //seoErrorIgnoredCharLengthDecl,
    //seoErrorIgnoredIntPrecision,
    //seoErrorIgnoredFPPrecision,
    //seoErrorIgnoredTimestampPrecision,
    //seoErrorIgnoredTimePrecision,
    //seoErrorIgnoredDateTimePrecision,
    //seoErrorIgnoredLeadFieldPrecision,
    //seoErrorIgnoredFracSecondsPrecision,
    seoErrorIgnoredArbitraryCheckConstraint
    //seoErrorIgnoredAssertionDefinition
    ];
  end;
end;

{ Misc functions }

function DBAccessModeToLockReason(Am: TMDBAccessMode): TRWWLockReason;
begin
  case Am of
    amReadShared: result := lrSharedRead;
    amReadRWShare: result := lrSharedWrite;
    amWriteRWShare: result := lrSharedWrite;
    amWriteExclusive: result := lrExclusiveWrite;
  else
    Assert(false);
    result := lrExclusiveWrite;
  end;
end;

function MakeCurrentBufSelector(const Tid: TTransactionId): TBufSelector;
begin
  result.Tid := Tid;
  result.SelType := abCurrent;
end;

function MakeNextBufSelector(const Tid: TTRansactionId): TBufSelector;
begin
  result.Tid := Tid;
  result.SelType := abNext;
end;

function MakeLatestBufSelector(const Tid: TTRansactionId): TBufSelector;
begin
  result.Tid := Tid;
  result.SelType := abLatest;
end;

{ TTransactionId }

class operator TTransactionId.Equal(const Left, Right: TTransactionID): Boolean;
begin
  result := (Left.G = Right.G);
end;

class operator TTransactionId.NotEqual(const Left, Right: TTransactionID): Boolean;
begin
  result := (Left.G <> Right.G);
end;

class function TTransactionId.Empty: TTransactionID;
begin
  FillChar(result, sizeof(Result), 0);
  result.G := result.G.Empty;
  result.Iso := TMDBIsolationlevel(0);
end;

class function TTransactionId.NewTransactionID(Iso: TMDBIsolationLevel): TTransactionID;
begin
  CreateGUID(result.G);
  result.Iso := Iso;
end;

{ TBufSelector }

class operator TBufSelector.Equal(const Left, Right: TBufSelector): Boolean;
begin
  result := (Left.Tid = Right.Tid) and (Left.SelType = Right.SelType);
end;

class operator TBufSelector.NotEqual(const Left, Right: TBufSelector): Boolean;
begin
  result := (Left.Tid <> Right.Tid) or (Left.SelType <> Right.SelType);
end;


{ TMemDBTempCachedFileStream }

constructor TMemDBTempCachedFileStream.Create(const FileName: string);
begin
  FFileName := FileName;
{$IFDEF MSWINDOWS}
  inherited Create(FileName, FILE_CACHE_SIZE);
{$ELSE}
  inherited Create(FileName, fmCreate);
{$ENDIF}
{$IFDEF USE_TRACKABLES}
  FProxy := TTrackProxy.Create;
  FProxy.Init(self);
{$ENDIF}
end;

destructor TMemDBTempCachedFileStream.Destroy;
var
  Tmp: string;
begin
  Tmp := FFileName;
  try
{$IFDEF USE_TRACKABLES}
    FProxy.Free;
{$ENDIF}
    inherited;
  finally
    if Length(Tmp) > 0 then
      SysUtils.DeleteFile(Tmp);
  end;
end;

{ TMemDBTempFileStream }

constructor TMemDBTempFileStream.Create(const FileName: string);
begin
  FFileName := FileName;
  inherited Create(FileName, fmCreate or fmShareExclusive);
{$IFDEF USE_TRACKABLES}
  FProxy := TTrackProxy.Create;
  FProxy.Init(self);
{$ENDIF}
end;

destructor TMemDBTempFileStream.Destroy;
var
  Tmp: string;
begin
  Tmp := FFileName;
  try
{$IFDEF USE_TRACKABLES}
    FProxy.Free;
{$ENDIF}
    inherited;
  finally
    if Length(Tmp) > 0 then
      SysUtils.DeleteFile(Tmp);
  end;
end;

{ Misc functions }

function CopyFieldNames(const S: TMDBFieldNames): TMDBFieldNames;
var
  i: integer;
begin
  SetLength(result, Length(S));
  for i := 0 to Pred(Length(Result)) do
    result[i] := S[i];
end;

function FieldNamesSame(const A, B: TMDBFieldNames): boolean;
var
  i: integer;
begin
  result := Length(A) = Length(B);
  if result then
    for i := 0 to Pred(Length(A)) do
      if not (A[i] = B[i]) then
      begin
        result := false;
        exit;
      end;
end;

procedure ClearUninitRec(var R: TMemDBFieldDataRec);
begin
  R.sVal := '';
  FillChar(R, sizeof(R), 0);
end;

procedure ClearUsedRec(var R: TMemDbFieldDataRec);
begin
  R.sVal := '';
  if R.FieldType = ftBlob then
  begin
    if R.Null then
    begin
      Assert(R.size = 0);
      Assert(not Assigned(R.Data));
    end
    else
    begin
      Assert(Assigned(R.Data) = (R.size <> 0));
      if Assigned(R.Data) then
        FreeMem(R.Data);
    end;
  end;
  FillChar(R, sizeof(R), 0);
end;

function CopyDataRecs(const A:TMemDbFieldDataRecs): TMemDbFieldDataRecs;
var
  i: integer;
begin
  SetLength(result, Length(A));
  for i := 0 to Pred(Length(Result)) do
    result[i] := A[i];
end;

function DataRecsSame(const S, O: TMemDBFieldDataRec): boolean;
begin
  result := (S.FieldType = O.FieldType)
    and (S.Null = O.Null);
  if result and not S.Null then
  begin
    case S.FieldType of
      ftInteger: result := S.i32Val = O.i32Val;
      ftCardinal: result := S.u32Val = O.u32Val;
      ftInt64: result := S.i64Val = O.i64Val;
      ftUint64: result := S.u64Val = O.u64Val;
      ftUnicodeString: result := S.sVal = O.sVal;
      ftDouble: result := S.dVal = O.dVal;
      ftBlob:
      begin
        Assert(Assigned(S.Data) = (S.size > 0));
        Assert(Assigned(O.Data) = (O.size > 0));
        result := (S.size = O.size)
          and (Assigned(S.Data) = Assigned(O.Data))
          and ((not Assigned(S.Data))
            or  (CompareMem(S.Data, O.Data, S.size)));
      end;
      ftGuid: result := S.gVal = O.gVal;
    else
      Assert(false);
      result := false;
    end;
  end;
end;

function GetAllIndexAttrs: TMDBIndexAttrs;
var
  A: TMDBIndexAttr;
begin
  result := [];
  for A := Low(A) to High(A) do
    Include(result, A);
end;

function GetV4IndexAttrs: TMDBIndexAttrs;
var
  A: TMDBIndexAttr;
begin
  result := [];
  for A := Low(A) to iaNotZero do
    Include(result, A);
end;

function CopyFieldOffsets(A: TFieldOffsets): TFieldOffsets;
var
  i: integer;
begin
  SetLength(result, Length(A));
  for i := 0 to Pred(Length(A)) do
    result[i] := A[i];
end;

{$IFDEF MSWINDOWS}
const
  PathSep = '\';
{$ELSE}
const
  PathSep = '/';
{$ENDIF}

procedure AppendTrailingDirSlash(var Path: string);
begin
  if Length(Path) > 0 then
  begin
    if (Path[Length(Path)] <> PathSep) then
      Path := Path + PathSep;
  end;
end;

function CompareGuids(const OtherGuid, OwnGuid: TGUID): integer;
var
  i: integer;
begin
{
    D1: LongWord;
    D2: Word;
    D3: Word;
    D4: array[0..7] of Byte;
}
  if OtherGuid.D1 > OwnGuid.D1 then
    result := 1
  else if OtherGuid.D1 < OwnGuid.D1 then
    result := -1
  else if OtherGuid.D2 > OwnGuid.D2 then
    result := 1
  else if OtherGuid.D2 < OwnGuid.D2 then
    result := -1
  else if OtherGuid.D3 > OwnGuid.D3 then
    result := 1
  else if OtherGuid.D3 < OwnGuid.D3 then
    result := -1
  else
  begin
    result := 0;
    for i := 0 to 7 do
    begin
      if OtherGuid.D4[i] > OwnGuid.D4[i] then
      begin
        result := 1;
        break;
      end
      else if OtherGuid.D4[i] < OwnGuid.D4[i] then
      begin
        result := -1;
        break;
      end;
    end;
  end
end;

{ TMemDBStats }

function MemDbGeneralRecordExceptions(EClass: SysUtils.ExceptClass;
                                             EMsg: string):TExceptionFilterAction;
begin
  while Assigned(EClass) do
  begin
    if (EClass = EMemDBInternalException)
      or (EClass = EMemDBConsistencyException)
      or (EClass = EMemDBAPIException)
      or (EClass = EMemDBConcurrencyException)
      or (EClass = EMemDBException) then
    begin
      result := tetaRecordException;
      exit;
    end;
    EClass := SysUtils.ExceptClass(EClass.ClassParent);
  end;
  result := tetaIgnore;
end;

procedure MemDbGeneralNoXlateExceptions(EClass: SysUtils.ExceptClass;
                              EMsg: string);
begin
  { NOP }
end;

function MemDbGeneralFilterExceptions(EClass: SysUtils.ExceptClass;
                                             EMsg: string):TExceptionFilterAction;
begin
  while Assigned(EClass) do
  begin
    if (EClass = EMemDBInternalException)
      or (EClass = EMemDBConsistencyException)
      or (EClass = EMemDBAPIException)
      or (EClass = EMemDBConcurrencyException)
      or (EClass = EMemDBException) then
    begin
      result := tetaThrowOnceAllRecorded;
      exit;
    end;
    EClass := SysUtils.ExceptClass(EClass.ClassParent);
  end;
  result := tetaIgnore;
end;

procedure MemDBGeneralXlateExceptions(EClass: SysUtils.ExceptClass;
                              EMsg: string);
begin
  while Assigned(EClass) do
  begin
    if EClass = EMemDBInternalException then
      raise EMemDBInternalException.Create(EMsg);
    if EClass = EMemDBConsistencyException then
      raise EMemDBConsistencyException.Create(EMsg);
    if EClass = EMemDBAPIException then
      raise EMemDBAPIException.Create(EMsg);
    if EClass = EMemDBConcurrencyException then
      raise EMemDBConcurrencyException.Create(EMsg);
    if EClass = EMemDBException then
      raise EMemDbException.Create(EMsg);
    EClass := SysUtils.ExceptClass(EClass.ClassParent);
  end;
end;

function OptionalSQLErrorString(ErrType: TMemDBSQLErrorOption): string;
begin
  case ErrType of
    seoErrorNatCharAsUtf8: result := 'National character string interpreted as plain UTF-8 string.';
    seoErrorIgnoredCharSetSpecification: result := 'Character set specification ignored. Interpreting as UTF-8.';
    seoErrorIgnoredCharSetDefinition: result := 'Character set definition in schema ignored.';
    seoErrorIgnoredCharSetCreation: result := 'Create character set ignored.';
    seoErrorIgnoredCharSetDrop: result := 'Drop character set ignored.';
    seoErrorIgnoredTimeZoneInLiteral: result := 'Time zone ignored in timestamp string.';
    seoErrorRepresentCharsAsStrings: result := 'Representing single chars as strings.';
    seoErrorRepresentBitsAsStrings: result := 'Representing single bits as bit strings.';
    seoErrorIgnoredCharLengthDecl: result := 'Character string type length declaration ignored.';
    seoErrorIgnoredIntPrecision: result := 'Integer precision ignored in type.';
    seoErrorIgnoredFPPrecision: result := 'Floating point precision ignored in type.';
    seoErrorIgnoredTimestampPrecision: result := 'Timestamp precision ignored.';
    seoErrorIgnoredTimePrecision: result := 'Time precision ignored.';
    seoErrorIgnoredDateTimePrecision: result := 'Datetime field precision ignored.';
    seoErrorIgnoredLeadFieldPrecision: result := 'Leading field precision ignored.';
    seoErrorIgnoredFracSecondsPrecision: result := 'Fractional seconds precision ignored.';
    seoErrorIgnoredArbitraryCheckConstraint: result := 'Arbitrary check constraint ignored (not yet supported).';
    seoErrorIgnoredAssertionDefinition: result := 'Assertion definition ignored. (not yet supported)';
  else
    Assert(false);
    result := 'Unknown error type.';
  end;
end;

initialization
{$IFDEF DBG_UNDER_COMMIT_LOCK}
  DbgUnderCommitLock := 0;
{$ENDIF}

  AllIndexAttrs := GetAllIndexAttrs;
  V4IndexAttrs := GetV4IndexAttrs;
  with MemDBXlateExceptions[0] do
  begin
    FilterFunc := MemDBGeneralFilterExceptions;
    XlatorFunc := MemDBGeneralXlateExceptions;
    Next := @MemDBXlateExceptions[1];
  end;
  with MemDBXlateExceptions[1] do
  begin
    FilterFunc := ParalleliserPropagateCommonExceptions;
    XLatorFunc := ParalleliserForwardCommonExceptions;
    Next := nil;
  end;
  with MemDBRecordAndSwallowExceptions[0] do
  begin
    FilterFunc := MemDBGeneralRecordExceptions;
    XlatorFunc := MemDBGeneralNoXlateExceptions;
    Next := @MemDBRecordAndSwallowExceptions[1];
  end;
  with MemDBRecordAndSwallowExceptions[1] do
  begin
    FilterFunc := ParalleliserRecordCommonExceptions;
    XLatorFunc := ParalleliserNoForwardCommonExceptions;
    Next := nil;
  end;

  //N.B. When you do things in parallel, even commits and rollbacks under the
  //MetaIndex lock involve some degree of memory allocation and freeing.
  //Calling sleep whilst under that lock is fairly terminal for performance.

  //This is mitigated for indexes with the index caches.
  //For general DB commit/rollback path entity list cache handles most alloc
  //cases.

  //Despite this, might want to set sleep on contention to true do debug performance
  //cases where you want to remove as much contention / memory pressure in critical
  //paths as possible.

  //N.B There's a bug in the Delphi XE4 version of SysFreeMem where this flag is
  //not correctly checked. If you're seeing poor performance, perhaps time to upgrade
  //to a newer version.
  GoPatchFreeMem;
  System.NeverSleepOnMMThreadContention := true;
end.
