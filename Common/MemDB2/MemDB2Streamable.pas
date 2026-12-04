unit MemDb2Streamable;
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

{
  In memory database.
  Classes for streamable and/or ref counted datastructures.
  No "algorithmic" code here, just data defs, and what's required for
  streaming / copying.
}

interface

uses
  SysUtils,
{$IFDEF USE_TRACKABLES}
  Trackables,
{$ENDIF}
  MemDb2Misc, Classes, Reffed;

type
  //DB Reffed: Multi-buffered classes,
  //allowing for pinning, ref counting, atomic switchover, etc

  //Streamables now subclasses of this.

{$IFDEF USE_TRACKABLES}
  TMemDBStreamable = class(TTrackedReffed)
{$ELSE}
  TMemDBStreamable = class(TReffed)
{$ENDIF}
  public
    constructor Create; virtual;

    procedure Assign(Source: TMemDBStreamable); virtual;
    procedure DeepAssign(Source: TMemDBStreamable); virtual;
    function Same(Other: TMemDBStreamable):boolean; virtual;
    procedure CommitPack; virtual;

    class function Clone(Source: TMemDBStreamable):TMemDBStreamable;
    class function DeepClone(Source: TMemDBStreamable):TMemDBStreamable;

    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); virtual; abstract;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); virtual; abstract;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); virtual; abstract;
  end;

  TMemDbStreamableClass = class of TMemDBStreamable;

  TMemStreamableList = class(TMemDBStreamable)
  private
    FList: TList;
  protected
    function LookaheadHelper(Stream: TStream): TMemDBStreamable;
    function GetCount: integer;
{$IFOPT C+}
    function GetItem(Idx: integer): TMemDBStreamable;
    procedure SetItem(Idx: integer; Item: TMemDBStreamable);
{$ELSE}
    function GetItem(Idx: integer): TMemDBStreamable; inline;
    procedure SetItem(Idx: integer; Item: TMemDBStreamable); inline;
{$ENDIF}
  public
    constructor Create; override;
    destructor Destroy; override;
    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure CommitPack; override;
    procedure ReleaseAndClear;

    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    function AddNoRef(Item: TMemDBStreamable): integer;
    procedure Clear;
    procedure Pack;
    property Count: Integer read GetCount;
    property Items[idx:integer]: TMemDBSTreamable read GetItem write SetItem; default;
  end;

  TMemRowFields = class(TMemStreamableList)
  private
    FSparse: boolean;
  public
    procedure CommitPack; override;
    property Sparse:boolean read FSparse write FSparse;
  end;

  //Delete sentinels *not* streamed to disk for
  //A/B buffer changes (handled by changetype).
  //But they *are* streamed to disk for vacancies in list structures.

  TMemDeleteSentinel = class(TMemDBStreamable)
  public
    procedure CommitPack; override;

    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
  end;

  TMemFieldDef = class(TMemDBStreamable)
  private
    FFieldType: TMDBFieldType;
    FFieldName: string;
    FFieldIndex: TFieldOffset;
  public
    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    property FieldType: TMDBFieldType read FFieldType write FFieldType;
    property FieldName: string read FFieldName write FFieldName;
    property FieldIndex: TFieldOffset read FFieldIndex write FFieldIndex;
  end;

  TMemFieldDefs = array of TMemFieldDef;

  TMemFieldData = class(TMemDBStreamable)
  protected
    procedure RecFromStream(Stream: TStream; var Rec: TMemDbFieldDataRec; const RDets: TMemDBJournalReplayDetails);
    procedure AssignCommon(Source: TMemDBStreamable);
  public
    FDataRec: TMemDbFieldDataRec;
    constructor Create; override;
    destructor Destroy; override;

    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
  end;

  TMemIndexDef = class(TMemDBStreamable)
  private
    FIndexName: string;
    FFieldNames: TMDBFieldNames;
    FIndexAttrs: TMDBIndexAttrs;
  protected
    function GetFieldName(i: integer): string;
    procedure SetFieldName(i: integer; const s:string);
    function GetFieldNameCount: integer;
    procedure SetFieldNameCount(i: integer);
  public
    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    property IndexName: string read FIndexName write FIndexName;
    property FieldNames[i: integer]: string read GetFieldName write SetFieldName;
    property FieldNameCount: integer read GetFieldNameCount write SetFieldNameCount;
    property FieldArray: TMDBFieldNames read FFieldNames; //Try to use this as a const parameter only ....
    property IndexAttrs: TMDBIndexAttrs read FIndexAttrs write FIndexAttrs;
  end;

  TMemEntityMetadataItem = class(TMemDBStreamable)
  private
    FEntityName: string;
  public
    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    property EntityName: string read FEntityName write FEntityName;
  end;

  TMemTableMetadataItem = class(TMemEntityMetadataItem)
  private
    FFieldDefs: TMemStreamableList;
    FIndexDefs: TMemStreamableList;
  public
    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure CommitPack; override;

    constructor Create; override;
    destructor Destroy; override;
    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    property FieldDefs: TMemStreamableList read FFieldDefs write FFieldDefs;
    property IndexDefs: TMemStreamableList read FIndexDefs write FIndexDefs;
  end;

  TMemForeignKeyMetadataItem = class(TMemEntityMetadataItem)
  private
    FTableReferer: string;
    FIndexReferer: string;
    FTableReferred: string;
    FIndexReferred: string;
    FStrictMatch: boolean;
  public
    procedure Assign(Source: TMemDBStreamable); override;
    procedure DeepAssign(Source: TMemDBStreamable); override;
    function Same(Other: TMemDBStreamable):boolean; override;
    procedure ToStream(Stream: TStream; const WDets: TMemDBCompatOptions); override;
    procedure FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    procedure CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails); override;
    property TableReferer: string read FTableReferer write FTableReferer;
    property IndexReferer: string read FIndexReferer write FIndexReferer;
    property TableReferred: string read FTableReferred write FTableReferred;
    property IndexReferred: string read FIndexReferred write FIndexReferred;
    property StrictMatch: boolean read FStrictMatch write FStrictMatch;
  end;

const
  S_BAD_AB_SELECTOR = 'A/B buffered data, bad selector for this operation.';
  S_BAD_TAG = 'Bad tag data in stream. Corrupted input file?';
  S_WRONG_TAG = 'Read wrong tag from data stream. Corrupted input file?';
  S_BAD_CHANGETYPE = 'Bad changetype data in stream. Corrupted input file?';
  S_JOURNAL_REPLAY_INCONSISTENT = 'Journal replay failed, state inconsistent. ';


  //V2 streaming definitions.
type
  TMemStreamTag = (
    mstDBStart,
    mstDBEnd,
    mstTableStart,
    mstTableEnd,
    mstFkStart,
    mstFkEnd,
    mstStringStart,
    mstStringEnd,
    mstTableUnchangedName,
    mstItemChangeType,
    mstDblBufferedStart,
    mstDblBufferedEnd,
    mstStreamableListStart,
    mstStreamableListEnd,
    DEPRECATED_previous1,
    mstFieldDefEnd,
    mstFieldDataStart,
    mstFieldDataEnd,
    DEPRECATED_previous2,
    mstIndexDefEnd,
    DEPRECATED_previous3,
    mstRowEnd,
    mstIndexedListStart,
    mstIndexedListEnd,
    mstDeleteSentinel,
    mstEntityMetadataStart,
    mstEntityMetadataEnd,
    mstTableMetadataStart,
    mstTableMetadataEnd,
    mstFKMetadataStart,
    mstFKMetadataEnd,
    DEPRECATED_previous4,
    mstFieldDefStartV2,
    DEPRECATED_previous5,
    DEPRECATED_previous6,
    mstIndexDefStartV4,
    DEPRECATED_previous7,
    DEPRECATED_previous8,
    mstRowStartV2,
    mstGuidStart,
    mstGuidEnd,
    mstDBStartV2,
    mstReservedForEscape,
    mstReservedForEscape2, //NB, can add after these. No longer FE, FF.
    mstFieldDataStartV2,
    mstIndexDefStartV5,
    mstFKMetadataStart2
  );

procedure WrTag(Stream: TStream; Tag: TMemStreamTag);
function RdTag(Stream: TStream): TMemStreamTag;
procedure ExpectTag(Stream: TStream; Tag: TMemStreamTag);
procedure WrStreamString(Stream: TStream; const S: string);
function RdStreamString(Stream: TStream): string;
procedure WrStreamChangeType(Stream: TStream; Changetype: TMDBChangeType);
function RdStreamChangeType(Stream: TStream): TMDBChangeType;
procedure WrGuid(Stream:TStream; const G:TGUID);
function RdGuid(Stream:TStream): TGUID;

function AssignedNotSentinel(X: TMemDBStreamable): boolean; inline;
function NotAssignedOrSentinel(X: TMemDBStreamable): boolean; inline;

procedure GetTxionSizeEstimate(JournalEntry: TStream; var TxionSizeEstimate: int64);

function MakeNullIncremental: TStream;

implementation

uses
  LockAbstractions, RTLConsts;

const
  S_MEM_DB_FIELD_TYPE = 'FieldType';
  S_MEM_DB_FIELD_VAL = 'FieldVal';
  S_MEM_DB_FIELD_LEN = 'FieldLen';
  S_MEM_DB_UNSTREAM_OOR = 'Unstream value: out of range for this type. Corrupted stream?';
  S_STREAMABLE_LIST_LOOKAHEAD_FAILED = 'Streamable list lookahead failed, tag: ';
  S_ASSIGN_UNSUPP_IN_PROXY = 'Reffed proxies do not support assignment.';
  S_NO_PACKING_SENTINELS = 'Sentinels cannot be packed.';
  S_FIELD_TYPE_NOT_STREAMABLE = 'Field type not streamable.';
  S_ASSIGN_UNSUPP_IN_META = 'Metadata does not support shallow assignment';

{ TMemDeleteSentinel }

procedure TMemDeleteSentinel.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
begin
  WrTag(Stream, mstDeleteSentinel);
end;

procedure TMemDeleteSentinel.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  ExpectTag(Stream, mstDeleteSentinel);
end;

procedure TMemDeleteSentinel.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  ExpectTag(Stream, mstDeleteSentinel);
end;

procedure TMemDeleteSentinel.CommitPack;
begin
  raise EMemDBInternalException.Create(S_NO_PACKING_SENTINELS);
end;

{ TMemDBStreamable }

procedure TMemDBStreamable.Assign(Source: TMemDBStreamable);
begin
  //Nothing. Make assign and deep assign totally separate.
end;

procedure TMemDBStreamable.DeepAssign(Source: TMemDBStreamable);
begin
  //Nothing. Make assign and deep assign totally separate.
end;

procedure TMemDBStreamable.CommitPack;
begin
  //Nothing, override for container classes.
end;

function TMemDBStreamable.Same(Other: TMemDBStreamable):boolean;
begin
  result := Assigned(Other) = Assigned(Self);
  if Assigned(Other) and Assigned(Self) then
    result := (Other is Self.ClassType) and (Self is Other.ClassType);
end;

class function TMemDBStreamable.Clone(Source: TMemDBStreamable):TMemDBStreamable;
var
  SrcClass: TMemDBStreamableClass;
begin
  if not Assigned(Source) then
    result := nil
  else
  begin
    Assert(Source.ClassType.InheritsFrom(TMemDBStreamable));
    SrcClass := TMemDBStreamableClass(Source.ClassType);
    result := SrcClass.Create;
    result.Assign(Source);
  end;
end;

class function TMemDBStreamable.DeepClone(Source: TMemDBStreamable):TMemDBStreamable;
var
  SrcClass: TMemDBStreamableClass;
begin
  if not Assigned(Source) then
    result := nil
  else
  begin
    Assert(Source.ClassType.InheritsFrom(TMemDBStreamable));
    SrcClass := TMemDBStreamableClass(Source.ClassType);
    result := SrcClass.Create;
    result.DeepAssign(Source);
  end;
end;


constructor TMemDBStreamable.Create;
begin
  inherited;
end;

{ TMemStreamableList }

constructor TMemStreamableList.Create;
begin
  inherited;
  FList := TList.Create;
end;

destructor TMemStreamableList.Destroy;
begin
  if Assigned(FList) then
    ReleaseAndClear;
  FList.Free;
  inherited;
end;

function TMemStreamableList.GetCount: integer;
begin
  result := FList.Count;
end;

function TMemStreamableList.GetItem(Idx: integer): TMemDBStreamable;
begin
{$IFOPT C+}
  result := FList.Items[idx];
{$ELSE}
  result := FList.List[idx];
{$ENDIF}
end;

procedure TMemStreamableList.SetItem(Idx: integer; Item: TMemDBStreamable);
begin
  FList.Items[idx] := Item;
end;

function TMemStreamableList.AddNoRef(Item: TMemDBStreamable): integer;
begin
  result := FList.Add(Item);
end;

procedure TMemStreamableList.Clear;
begin
  FList.Clear;
end;

procedure TMemStreamableList.Pack;
begin
  FList.Pack;
end;

function TMemStreamableList.LookaheadHelper(Stream: TStream): TMemDBStreamable;
var
  Pos: Int64;
  Tag: TMemStreamTag;
begin
  Pos := Stream.Position;
  Tag := RdTag(Stream);
  //All the tags we can have for something in a list.
  case Tag of
    mstFieldDefStartV2: result := TMemFieldDef.Create;
    mstFieldDataStart, mstFieldDataStartV2: result := TMemFieldData.Create;
    mstIndexDefStartV4, mstIndexDefStartV5: result := TMemIndexDef.Create;
    mstDeleteSentinel: result := TMemDeleteSentinel.Create;
  else
    raise EMemDBException.Create(S_STREAMABLE_LIST_LOOKAHEAD_FAILED + IntToStr(Ord(Tag)));
  end;
  Stream.Seek(Pos, TSeekOrigin.soBeginning);
end;


procedure TMemStreamableList.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
var
  Len, idx: integer;
begin
  inherited;
  WrTag(Stream, mstStreamableListStart);
  Len := self.Count;
  Stream.WriteBuffer(Len, sizeof(Len));
  for idx := 0 to Pred(Len) do
    self.Items[idx].ToStream(Stream, WDets);
  WrTag(Stream, mstStreamableListEnd);
end;

procedure TMemStreamableList.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  Len, idx: integer;
  NewItem: TMemDBStreamable;
begin
  inherited;
  ExpectTag(Stream, mstStreamableListStart);
  Stream.ReadBuffer(Len, sizeof(Len));
  ReleaseAndClear;
  for idx := 0 to Pred(Len) do
  begin
    NewItem := LookaheadHelper(Stream);
    NewItem.FromStream(Stream, RDets);
    AddNoRef(NewItem);
  end;
  ExpectTag(Stream, mstStreamableListEnd);
end;

procedure TMemStreamableList.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  Len, Idx: integer;
begin
  inherited;
  ExpectTag(Stream, mstStreamableListStart);
  Stream.ReadBuffer(Len, sizeof(Len));
  if Len <> Count then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
  for Idx := 0 to Pred(Count) do
    Items[idx].CheckSameAsStream(Stream, RDets);
  ExpectTag(Stream, mstStreamableListEnd);
end;

procedure TMemStreamableList.Assign(Source: TMemDBStreamable);
var
  i: integer;
  S: TMemStreamableList;
begin
  inherited;
  ReleaseAndClear;
  S := Source as TMemStreamableList;
  for i := 0 to Pred(S.Count) do
    AddNoRef(S.Items[i].AddRef as TMemDBStreamable);
end;

procedure TMemStreamableList.DeepAssign(Source: TMemDBStreamable);
var
  i: integer;
  S: TMemStreamableList;
begin
  inherited;
  ReleaseAndClear;
  S := Source as TMemStreamableList;
  for i := 0 to Pred(S.Count) do
    AddNoRef(DeepClone(S.Items[i]) as TMemDBStreamable);
end;

procedure TMemStreamableList.CommitPack;
var
  i: integer;
begin
  inherited;
  for i := 0 to Pred(Count) do
  begin
    if Assigned(Items[i]) then
    begin
      if Items[i] is TMemDeleteSentinel then
      begin
        Items[i].Release;
        Items[i] := nil;
      end
      else
        Items[i].CommitPack;
    end;
  end;
  Pack;
end;

function TMemStreamableList.Same(Other: TMemDBStreamable):boolean;
var
 O: TMemStreamableList;
 I: integer;
begin
  result := inherited;
  if Result then
  begin
    O := Other as TMemStreamableList;
    result := (O.Count = Count);
    if result then
    begin
      I := 0;
      while (I < Count) and result do
      begin
        result :=
          (Items[I] as TMemDBStreamable).Same(O.Items[I] as TMemDBStreamable);
        Inc(I);
      end;
    end;
  end;
end;

procedure TMemStreamableList.ReleaseAndClear;
var
  i: integer;
begin
  //Out of memory dtor, FList might be NIL.
  if Assigned(FList) then
  begin
    for i := 0 to Pred(Count) do
      Items[i].Release;
    Clear;
  end;
end;

{ TMemRowFields }

procedure TMemRowFields.CommitPack;
begin
  FSparse := false;
  inherited;
end;

{ TMemFieldDef }

procedure TMemFieldDef.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
begin
  WrTag(Stream, mstFieldDefStartV2);
  Stream.WriteBuffer(FFieldType, sizeof(FFieldType));
  WrStreamString(Stream, FFieldName);
  Stream.WriteBuffer(FFieldIndex, sizeof(FFieldIndex));
  WrTag(Stream, mstFieldDefEnd);
end;

procedure TMemFieldDef.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  ExpectTag(Stream, mstFieldDefStartV2);
  Stream.ReadBuffer(FFieldType, sizeof(FFieldType));
  if not ((FFieldType >= Low(FFieldType))  and (FFieldType <= High(FFieldType))) then
    raise EMemDBException.Create(S_MEM_DB_UNSTREAM_OOR);
  FFieldName := RdStreamString(Stream);
  Stream.ReadBuffer(FFieldIndex, sizeof(FFieldIndex));
  ExpectTag(Stream, mstFieldDefEnd);
end;

procedure TMemFieldDef.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  StreamFieldType: TMDBFieldType;
  StreamFieldName: string;
  StreamFieldIndex: TFieldOffset;
begin
  ExpectTag(Stream, mstFieldDefStartV2);
  Stream.ReadBuffer(StreamFieldType, sizeof(StreamFieldType));
  if StreamFieldType <> FFieldType then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
  StreamFieldName := RdStreamString(Stream);
  if CompareStr(StreamFieldName, FieldName) <> 0 then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
  Stream.ReadBuffer(StreamFieldIndex, sizeof(StreamFieldIndex));
  if StreamFieldIndex <> FFieldIndex then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);

  ExpectTag(Stream, mstFieldDefEnd);
end;

procedure TMemFieldDef.Assign(Source: TMemDBStreamable);
var
  S: TMemFieldDef;
begin
  inherited;
  S := Source as TMemFieldDef;
  FFieldType := S.FFieldType;
  FFieldName := S.FFieldName;
  FFieldIndex := S.FFieldIndex;
end;

procedure TMemFieldDef.DeepAssign(Source: TMemDBStreamable);
var
  S: TMemFieldDef;
begin
  inherited;
  S := Source as TMemFieldDef;
  FFieldType := S.FFieldType;
  FFieldName := S.FFieldName;
  FFieldIndex := S.FFieldIndex;
end;

function TMemFieldDef.Same(Other: TMemDBStreamable): boolean;
var
  O: TMemFieldDef;
begin
  result := inherited;
  if result then
  begin
    O := Other as TMemFieldDef;
    result :=
      (FFieldType = O.FFieldType) and
      (FFieldName = O.FFieldName) and
      (FFieldIndex = O.FFieldIndex);
  end;
end;

{ TMemIndexDef }

function TMemIndexDef.GetFieldName(i: integer): string;
begin
  result := FFieldNames[i];
end;

procedure TMemIndexDef.SetFieldName(i: integer; const s:string);
begin
  FFieldNames[i] := s;
end;

function TMemIndexDef.GetFieldNameCount: integer;
begin
  result := Length(FFieldNames);
end;

procedure TMemIndexDef.SetFieldNameCount(i: integer);
begin
  SetLength(FFieldNames, i);
end;

procedure TMemIndexDef.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
var
  i:integer;
begin
  WrTag(Stream, mstIndexDefStartV5);
  WrStreamString(Stream, FIndexName);
  i := Length(FFieldNames);
  Stream.WriteBuffer(i, sizeof(i));
  for i := 0 to Pred(Length(FFieldNames)) do
    WrStreamString(Stream, FFieldNames[i]);
  Stream.WriteBuffer(FIndexAttrs, sizeof(FIndexAttrs));
  WrTag(Stream, mstIndexDefEnd);
end;

procedure TMemIndexDef.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  i: integer;
  Tag: TMemStreamTag;
begin
  Tag := RdTag(Stream);
  if not (Tag in [mstIndexDefStartV4, mstIndexDefStartV5]) then
    raise EMemDBException.Create(S_BAD_TAG);

  FIndexName := RdStreamString(Stream);
  Stream.ReadBuffer(i, sizeof(i));
  SetLength(FFieldNames, i);
  for i := 0 to Pred(Length(FFieldNames)) do
    FFieldNames[i] := RdStreamString(Stream);

  Stream.ReadBuffer(FIndexAttrs, sizeof(FIndexAttrs));
  if Tag = mstIndexDefStartV4 then
  begin
    //Don't expect later attrs set.
    if FIndexAttrs - V4IndexAttrs <> [] then
      raise EMemDBException.Create(S_MEM_DB_UNSTREAM_OOR);
    //Must quietly set notNull attr for older indexes to allow to work with FKeys.
    Include(FIndexAttrs, iaNotNull);
  end
  else
  begin
    if FIndexAttrs - AllIndexAttrs <> [] then
      raise EMemDBException.Create(S_MEM_DB_UNSTREAM_OOR);
  end;

  ExpectTag(Stream, mstIndexDefEnd);
end;

procedure TMemIndexDef.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  Tag: TMemStreamTag;
  LclIndexName: string;
  LclFieldNames: TMDBFieldNames;
  LclIndexAttrs: TMDBIndexAttrs;
  i: integer;
begin
  Tag := RdTag(Stream);
  if not (Tag in [mstIndexDefStartV4, mstIndexDefStartV5]) then
    raise EMemDBException.Create(S_BAD_TAG);

  LclIndexName := RdStreamString(Stream);
  if CompareStr(FIndexName, LclIndexName) <> 0 then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);

  Stream.ReadBuffer(i, sizeof(i));
  SetLength(LclFieldNames, i);
  for i := 0 to Pred(Length(LclFieldNames)) do
    LclFieldNames[i] := RdStreamString(Stream);

  if not FieldNamesSame(FFieldNames, LclFieldNames) then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);

  Stream.ReadBuffer(LclIndexAttrs, sizeof(LclIndexAttrs));
  if Tag = mstIndexDefStartV4 then
    Include(LclIndexAttrs, iaNotNull);

  if LclIndexAttrs <> FIndexAttrs then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);

  ExpectTag(Stream, mstIndexDefEnd);
end;

procedure TMemIndexDef.Assign(Source: TMemDBStreamable);
var
  S: TMemIndexDef;
begin
  inherited;
  S := Source as TMemIndexDef;
  FIndexName := S.FIndexName;
  FFieldNames := CopyFieldNames(S.FFieldNames);
  FIndexAttrs := S.FIndexAttrs;
end;

procedure TMemIndexDef.DeepAssign(Source: TMemDBStreamable);
var
  S: TMemIndexDef;
begin
  inherited;
  S := Source as TMemIndexDef;
  FIndexName := S.FIndexName;
  FFieldNames := CopyFieldNames(S.FFieldNames);
  FIndexAttrs := S.FIndexAttrs;
end;

function TMemIndexDef.Same(Other: TMemDBStreamable): boolean;
var
  O: TMemIndexDef;
begin
  result := inherited;
  if result then
  begin
    O := Other as TMemIndexDef;
    result :=
      (FIndexName = O.FIndexName) and
      FieldNamesSame(FFieldNames, O.FFieldNames) and
      (FIndexAttrs = O.FIndexAttrs);
  end;
end;

{ TMemFieldData }

procedure TMemFieldData.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
begin
  WrTag(Stream, mstFieldDataStartV2);
  Stream.WriteBuffer(FDataRec.FieldType, sizeof(FDataRec.FieldType));
  Stream.WriteBuffer(FDataRec.Null, sizeof(FDataRec.Null));
  if not FDataRec.Null then
  begin
    case FDataRec.FieldType of
      ftInteger: Stream.WriteBuffer(FDataRec.i32Val, sizeof(FDataRec.i32Val));
      ftCardinal: Stream.WriteBuffer(FDataRec.u32Val, sizeof(FDataRec.u32Val));
      ftInt64: Stream.WriteBuffer(FDataRec.i64Val, sizeof(FDataRec.i64Val));
      ftUint64: Stream.WriteBuffer(FDataRec.u64Val, sizeof(FDataRec.u64Val));
      ftUnicodeString: WrStreamString(Stream, FDataRec.sVal);
      ftDouble: Stream.WriteBuffer(FDataRec.dVal, sizeof(FDataRec.dVal));
      ftBlob:
      begin
        Stream.WriteBuffer(FDataRec.size, sizeof(FDataRec.size));
        if FDataRec.size > 0 then
          if Stream.Write(FDataRec.Data^, FDataRec.size) <> FDataRec.size then
            raise EWriteError.CreateRes(@SWriteError)
      end;
      ftGuid: Stream.WriteBuffer(FDataRec.gVal, sizeof(FDataRec.gVal));
    else
      raise EMemDBInternalException.Create(S_FIELD_TYPE_NOT_STREAMABLE);
    end;
  end;
  WrTag(Stream, mstFieldDataEnd);
end;

procedure TMemFieldData.RecFromStream(Stream: TStream; var Rec: TMemDbFieldDataRec; const RDets: TMemDBJournalReplayDetails);
var
  StartTag: TMemStreamTag;
begin
  ClearUsedRec(Rec);

  StartTag := RdTag(Stream);
  if not (StartTag in [mstFieldDataStart, mstFieldDataStartV2]) then
    raise EMemDBException.Create(S_BAD_TAG);
  Stream.ReadBuffer(Rec.FieldType, sizeof(Rec.FieldType));

  if StartTag = mstFieldDataStartV2 then
    Stream.ReadBuffer(Rec.Null, sizeof(Rec.Null))
  else
    Rec.Null := false;
  if not Rec.Null then
  begin
    case Rec.FieldType of
      ftInteger: Stream.ReadBuffer(Rec.i32Val, sizeof(Rec.i32Val));
      ftCardinal: Stream.ReadBuffer(Rec.u32Val, sizeof(Rec.u32Val));
      ftInt64: Stream.ReadBuffer(Rec.i64Val, sizeof(Rec.i64Val));
      ftUint64: Stream.ReadBuffer(Rec.u64Val, sizeof(Rec.u64Val));
      ftUnicodeString: Rec.sVal := RdStreamString(Stream);
      ftDouble: Stream.ReadBuffer(Rec.dVal, sizeof(Rec.dVal));
      ftBlob:
      begin
        Stream.ReadBuffer(Rec.size, sizeof(Rec.size));
        if Rec.size > 0 then
        begin
          GetMem(Rec.Data, Rec.size);
          if Stream.Read(Rec.Data^, Rec.size) <> Rec.Size then
            raise EReadError.Create(SReadError);
        end;
      end;
      ftGuid: Stream.ReadBuffer(Rec.gVal, sizeof(Rec.gVal));
    else
      raise EMemDBException.Create(S_MEM_DB_UNSTREAM_OOR);
    end;
  end;
  ExpectTag(Stream, mstFieldDataEnd);
end;


procedure TMemFieldData.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  try
    RecFromStream(Stream, FDataRec, RDets);
  except
    if (FDataRec.FieldType = ftBlob) then
    begin
      FreeMem(FDataRec.Data);
      FDataRec.Data := nil;
      FDataRec.size := 0;
    end;
    raise;
  end;
end;

procedure TMemFieldData.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  LocalRec: TMemDbFieldDataRec;
  OK: boolean;
begin
  ClearUninitRec(LocalRec);
  try
    RecFromStream(Stream, LocalRec, RDets);
    OK := DataRecsSame(FDataRec, LocalRec);
  finally
    if (LocalRec.FieldType = ftBlob) then
      FreeMem(LocalRec.Data);
  end;
  if not OK then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
end;

procedure TMemFieldData.AssignCommon(Source: TMemDBStreamable);
var
  S: TMemFieldData;
begin
  inherited;
  S := Source as TMemFieldData;
  ClearUsedRec(FDataRec);
  FDataRec.FieldType := S.FDataRec.FieldType;
  FDataRec.Null := S.FDataRec.Null;
  if FDataRec.FieldType = ftBlob then
  begin
    Assert((not S.FDataRec.Null) or (S.FDataRec.size = 0));
    Assert(Assigned(S.FDataRec.Data) = (S.FDataRec.size > 0));
    try
      if Assigned(S.FDataRec.Data) then
      begin
        GetMem(FDataRec.Data, S.FDataRec.size);
        Move(S.FDataRec.Data^, FDataRec.Data^, S.FDataRec.size);
        FDataRec.size := S.FDataRec.size;
      end
      else
      begin
        FDataRec.size := 0;
        FDataRec.Data := nil;
      end;
    except
      FreeMem(FDataRec.Data);
      FDataRec.size := 0;
      FDataRec.Data := nil;
      raise;
    end;
  end
  else
    FDataRec := S.FDataRec;
end;

procedure TMemFieldData.Assign(Source: TMemDBStreamable);
begin
  inherited;
  AssignCommon(Source);
end;

procedure TMemFieldData.DeepAssign(Source: TMemDBStreamable);
begin
  inherited;
  AssignCommon(Source);
end;

constructor TMemFieldData.Create;
begin
  inherited;
  //Don't think this is necessary, fields initially set to 0.
  ClearUninitRec(FDataRec);
end;

destructor TMemFieldData.Destroy;
begin
  ClearUsedRec(FDataRec);
  inherited;
end;


function TMemFieldData.Same(Other: TMemDBStreamable): boolean;
var
  O: TMemFieldData;
begin
  result := inherited;
  if result then
  begin
    O := Other as TMemFieldData;
    result := DataRecsSame(FDataRec, O.FDataRec);
  end;
end;

{ TMemEntityMetadataItem }

procedure TMemEntityMetadataItem.Assign(Source: TMemDBStreamable);
var
  S: TMemEntityMetadataItem;
begin
  inherited;
  S:= Source as TMemEntityMetadataItem;
  FEntityName := S.FEntityName;
end;

procedure TMemEntityMetadataItem.DeepAssign(Source: TMemDBStreamable);
var
  S: TMemEntityMetadataItem;
begin
  inherited;
  S:= Source as TMemEntityMetadataItem;
  FEntityName := S.FEntityName;
end;

function TMemEntityMetadataItem.Same(Other: TMemDBStreamable):boolean;
var
  O: TMemEntityMetadataItem;
begin
  result := inherited;
  if result then
  begin
    O := Other as TMemEntityMetadataItem;
    result := result and (FEntityName = O.FEntityName);
  end;
end;

procedure TMemEntityMetadataItem.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
begin
  WrTag(Stream, mstEntityMetadataStart);
  WrStreamString(Stream, FEntityName);
  WrTag(Stream, mstEntityMetadataEnd);
end;

procedure TMemEntityMetadataItem.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  ExpectTag(Stream, mstEntityMetadataStart);
  FEntityName := RdStreamString(Stream);
  ExpectTag(Stream, mstEntityMetadataEnd);
end;

procedure TMemEntityMetadataItem.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  SS: string;
begin
  ExpectTag(Stream, mstEntityMetadataStart);
  SS := RdStreamString(Stream);
  if CompareStr(SS, FEntityName) <> 0 then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
  ExpectTag(Stream, mstEntityMetadataEnd);
end;

{ TMemTableMetadataItem }

procedure TMemTableMetadataItem.Assign(Source: TMemDBStreamable);
begin
  raise EMemDBInternalException.Create(S_ASSIGN_UNSUPP_IN_META);
  //not clear where / at what point we need to make the assignment,
  //and where we ref as opposed to cloning.
  //Shallow ref of lists? Shallow ref of list items??
  inherited;
end;

procedure TMemTableMetadataItem.DeepAssign(Source: TMemDBStreamable);
var
  S: TMemTableMetadataItem;
begin
  inherited;
  S := Source as TMemTableMetadataItem;
  FFieldDefs.Release;
  FIndexDefs.Release;
  FFieldDefs := DeepClone(S.FFieldDefs) as TMemStreamableList;
  FIndexDefs := DeepClone(S.FIndexDefs) as TMemStreamableList;
end;

procedure TMemTableMetadataItem.CommitPack;
begin
  inherited;
  FFieldDefs.CommitPack;
  FIndexDefs.CommitPack;
end;

function TMemTableMetadataItem.Same(Other: TMemDBStreamable):boolean;
var
  O: TMemTableMetadataItem;
begin
  result := inherited;
  if result then
  begin
    O := Other as TMemTableMetadataItem;
    result := FFieldDefs.Same(O.FFieldDefs) and FIndexDefs.Same(O.FIndexDefs);
  end;
end;

constructor TMemTableMetadataItem.Create;
begin
  inherited;
  FFieldDefs := TMemStreamableList.Create;
  FIndexDefs := TMemStreamableList.Create;
end;

destructor TMemTableMetadataItem.Destroy;
begin
  FFieldDefs.Release;
  FIndexDefs.Release;
  inherited;
end;

procedure TMemTableMetadataItem.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
begin
  WrTag(Stream, mstTableMetadataStart);
  inherited;
  FFieldDefs.ToStream(Stream, WDets);
  FIndexDefs.ToStream(Stream, WDets);
  WrTag(Stream, mstTableMetadataEnd);
end;

procedure TMemTableMetadataItem.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  ExpectTag(Stream, mstTableMetadataStart);
  inherited;
  FFieldDefs.FromStream(Stream, RDets);
  FIndexDefs.FromStream(Stream, RDets);
  ExpectTag(Stream, mstTableMetadataEnd);
end;

procedure TMemTableMetadataItem.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
begin
  ExpectTag(Stream, mstTableMetadataStart);
  inherited;
  FFieldDefs.CheckSameAsStream(Stream, RDets);
  FIndexDefs.CheckSameAsStream(Stream, RDets);
  ExpectTag(Stream, mstTableMetadataEnd);
end;

{ TMemForeignKeyMetadataItem }

procedure TMemForeignKeyMetadataItem.Assign(Source: TMemDBStreamable);
var
  S: TMemForeignKeyMetadataItem;
begin
  inherited;
  S:= Source as TMemForeignKeyMetadataItem;
  FTableReferer := S.FTableReferer;
  FIndexReferer := S.FIndexReferer;
  FTableReferred := S.FTableReferred;
  FIndexReferred := S.FIndexReferred;
end;

procedure TMemForeignKeyMetadataItem.DeepAssign(Source: TMemDBStreamable);
var
  S: TMemForeignKeyMetadataItem;
begin
  inherited;
  S:= Source as TMemForeignKeyMetadataItem;
  FTableReferer := S.FTableReferer;
  FIndexReferer := S.FIndexReferer;
  FTableReferred := S.FTableReferred;
  FIndexReferred := S.FIndexReferred;
end;

function TMemForeignKeyMetadataItem.Same(Other: TMemDBStreamable):boolean;
var
  O: TMemForeignKeyMetadataItem;
begin
  result := inherited;
  if result then
  begin
    O := Other as TMemForeignKeyMetadataItem;
    result := result and (FTableReferer = O.FTableReferer)
      and (FTableReferred = O.FTableReferred)
      and (FIndexReferer = O.FIndexReferer)
      and (FIndexReferred = O.FIndexReferred);
  end;
end;

procedure TMemForeignKeyMetadataItem.ToStream(Stream: TStream; const WDets: TMemDBCompatOptions);
begin
  WrTag(Stream, mstFKMetadataStart2);
  inherited;
  WrStreamString(Stream, FTableReferer);
  WrStreamString(Stream, FIndexReferer);
  WrStreamString(Stream, FTableReferred);
  WrStreamString(Stream, FIndexReferred);
  Stream.WriteBuffer(FStrictMatch, sizeof(FStrictMatch));
  WrTag(Stream, mstFKMetadataEnd);
end;

procedure TMemForeignKeyMetadataItem.FromStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  Tag: TMemStreamTag;
begin
  Tag := RdTag(Stream);
  if not (Tag in [mstFKMetadataStart, mstFKMetadataStart2]) then
    raise EMemDBException.Create(S_BAD_TAG);
  inherited;
  FTableReferer := RdStreamString(Stream);
  FIndexReferer := RdStreamString(Stream);
  FTableReferred := RdStreamString(Stream);
  FIndexReferred := RdStreamString(Stream);
  if Tag = mstFKMetadataStart2 then
    Stream.ReadBuffer(FStrictMatch, sizeof(FStrictMatch))
  else
    FStrictMatch := true;
  ExpectTag(Stream, mstFKMetadataEnd);
end;

procedure TMemForeignKeyMetadataItem.CheckSameAsStream(Stream: TStream; const RDets: TMemDBJournalReplayDetails);
var
  LclTableReferer,
  LclIndexReferer,
  LclTableReferred,
  LclIndexReferred: string;
  LclStrict: boolean;
  Tag: TMemStreamTag;

begin
  Tag := RdTag(Stream);
  if not (Tag in [mstFKMetadataStart, mstFKMetadataStart2]) then
    raise EMemDBException.Create(S_BAD_TAG);
  inherited;
  LclTableReferer := RdStreamString(Stream);
  LclIndexReferer := RdStreamString(Stream);
  LclTableReferred := RdStreamString(Stream);
  LclIndexReferred := RdStreamString(Stream);
  if Tag = mstFKMetadataStart2 then
    Stream.ReadBuffer(LclStrict, sizeof(LclStrict))
  else
    LclStrict := true;
  if (CompareStr(LclTableReferer, FTableReferer) <> 0) or
    (CompareStr(LclIndexReferer, FIndexReferer) <> 0) or
    (CompareStr(LclTableReferred, FTableReferred) <> 0) or
    (LclStrict <> FStrictMatch) or
    (CompareStr(LclIndexReferred, FIndexReferred) <> 0) then
    raise EMemDBException.Create(S_JOURNAL_REPLAY_INCONSISTENT);
  ExpectTag(Stream, mstFKMetadataEnd);
end;

//V2 streaming functions and helpers.

procedure WrTag(Stream: TStream; Tag: TMemStreamTag);
begin
  //Extra range checking...
  Assert((Tag >= Low(Tag)) and (Tag <= High(Tag)));
  Stream.WriteBuffer(Tag, sizeof(Tag));
end;

function RdTag(Stream: TStream): TMemStreamTag;
begin
  Stream.ReadBuffer(result, sizeof(result));
  if not ((result >= Low(result)) and (result <= High(result))) then
    raise EMemDBException.Create(S_BAD_TAG);
end;

procedure ExpectTag(Stream: TStream; Tag: TMemStreamTag);
var
  RdTag: TMemStreamTag;
begin
  Stream.ReadBuffer(RdTag, sizeof(RdTag));
  if not ((RdTag >= Low(RdTag)) and (RdTag <= High(RdTag))) then
    raise EMemDBException.Create(S_BAD_TAG);
  if RdTag <> Tag then
    raise EMemDBException.Create(S_WRONG_TAG);
end;

//Would like not to have string tags in the stream as well,
//but reading a bad length marker could be a bit terminal.

procedure WrGuid(Stream:TStream; const G:TGUID);
begin
  WrTag(Stream, mstGuidStart);
  Stream.WriteBuffer(G, sizeof(G));
  WrTag(Stream, mstGuidEnd);
end;

function RdGuid(Stream:TStream): TGUID;
begin
  ExpectTag(Stream, mstGuidStart);
  Stream.ReadBuffer(result, sizeof(result));
  ExpectTag(Stream, mstGuidEnd);
end;

procedure WrStreamString(Stream: TStream; const S: string);
var
  Len: integer;
begin
  WrTag(Stream, mstStringStart);
  Len := S.Length;
  Stream.WriteBuffer(Len, sizeof(Len));
  if Len > 0 then
    if Stream.Write(S[1], Len * sizeof(S[1])) <> Len * sizeof(S[1]) then
        raise EWriteError.CreateRes(@SWriteError);
  WrTag(Stream, mstStringEnd);
end;

function RdStreamString(Stream: TStream): string;
var
  Len: integer;
begin
  ExpectTag(Stream, mstStringStart);
  Stream.ReadBuffer(Len, sizeof(Len));
  SetLength(result, Len);
  if Len > 0 then
    if Stream.Read(result[1], Len * sizeof(result[1])) <> Len * sizeof(result[1]) then
      raise EReadError.Create(SReadError);
  ExpectTag(Stream, mstStringEnd);
end;

procedure WrStreamChangeType(Stream: TStream; Changetype: TMDBChangeType);
begin
  WrTag(Stream, mstItemChangeType);
  Assert((Changetype >= Low(Changetype)) and (Changetype <= High(Changetype)));
  Stream.WriteBuffer(Changetype, sizeof(Changetype));
end;

function RdStreamChangeType(Stream: TStream): TMDBChangeType;
begin
  ExpectTag(Stream, mstItemChangeType);
  Stream.ReadBuffer(result, sizeof(result));
  if not ((result >= Low(result)) and (result <= High(result))) then
    raise EMemDBException.Create(S_BAD_CHANGETYPE);
end;

function AssignedNotSentinel(X: TMemDBStreamable): boolean;
begin
  result := Assigned(X) and (not (X is TMemDeleteSentinel));
end;

function NotAssignedOrSentinel(X: TMemDBStreamable): boolean;
begin
  result := (not Assigned(X)) or (X is TMemDeleteSentinel);
end;

procedure GetTxionSizeEstimate(JournalEntry: TStream; var TxionSizeEstimate: int64);
var
  JPos: int64;
  Tag: TMemStreamTag;
begin
  TxionSizeEstimate := 0;
  if Assigned(JournalEntry) then
  begin
    JPos := JournalEntry.Position;
    try
      Tag := RdTag(JournalEntry);
      if Tag = mstDBStartV2 then
        JournalEntry.ReadBuffer(TxionSizeEstimate, sizeof(TxionSizeEstimate))
      else
        TxionSizeEstimate := JournalEntry.Size - JournalEntry.Position;
    finally
      JournalEntry.Seek(JPos, soFromBeginning);
    end;
  end;
end;

function MakeNullIncremental: TStream;
begin
  result := TMemoryStream.Create;
  WrTag(result, mstDBStart);
  WrTag(result, mstDBEnd);
end;


end.
