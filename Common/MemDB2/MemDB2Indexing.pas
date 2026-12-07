unit MemDB2Indexing;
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
  In memory database. Indexing and constraint code.
}

interface

uses
{$IFDEF USE_TRACKABLES}
  Trackables,
{$ENDIF}
  MemDB2Misc, MemDB2Streamable, CowTree, IndexedStore, Reffed, Classes,
  LSLCache;

type
  TMemDbIndexLeafGeneric = class;
  TMemDBNodeCache = class;

  TMemDBNodeCacheProxy = class(TLSLObject)
  private
    FNodeCache: TMemDBNodeCache;
  public
    constructor Create;
    destructor Destroy; override;
    procedure CreateFromCache(Cache: TLSLCache);override;
    procedure Reset(Cache: TLSLCache);override;
    property NodeCache: TMemDbNodeCache read FNodeCache;
  end;

  TMemDBNodeCache = class(TReffedCache)
  protected
    FPtrs: TList;
    FPinCache: TObject;
  protected
    function GetCount: integer;
    function GetCapacity: integer;
    procedure SetCapacity(Capacity: integer);
  public
    constructor Create;
    destructor Destroy; override;
    //These cached functions to do with getting / putting nodes in the cache.
    function GetFromCache: TReffed; override;
    function PutToCache(Reffed: TReffed): boolean; override;
    //These functions to do with caching the caches(!)
    procedure TrimForCacheCache;

    property PinCache: TObject read FPinCache;
    property Capacity: integer read GetCapacity write SetCapacity;
    property Count: integer read GetCount;

  end;

  { Quick reminder. Indexes are *immutable* once created,
    so provided you add-ref the root, you're good }
  TMemDBIndexGeneric = class(TCowTree)
  private
    FParentIndex: TMemDBIndexGeneric;
    FRoot: TMemDBIndexLeafGeneric;
    FNext: TMemDBIndexLeafGeneric;
  protected
    FStandbyCache: TMemDBNodeCache;
    FCacheProxy: TMemDBNodeCacheProxy;

    function SelToRoot(Sel: TAbSelType): TMemDBIndexLeafGeneric;
    function GetNodeCache: TMemDBNodeCache;
  public
    constructor Create; virtual;
    procedure CreateCachedInternals(const Tid: TTransactionId; Internal: boolean);
    destructor Destroy; override;
    function Clone(const Tid: TTransactionId): TMemDBIndexGeneric; virtual;

    //We don't inc/dec the ref for leaves with user ops here,
    //but other cursor handling code might.
    function Locate(Sel: TAbSelType; Pos: TMemAPIPosition; Cur: TMemDBIndexLeafGeneric): TMemDBIndexLeafGeneric;
    function CheckNonAliasedPresent(Sel: TAbSelType;
                                    Node: TMemDBIndexLeafGeneric;
                                    var FoundAlias:TMemDBIndexLeafGeneric): boolean;

    //Add / remove guaranteed to add or remove in the tree, but
    //you may have to do a bit of hunting to find the right node from the row.

    //Cloned indexes, add and remove from current (cloned) only.
    //Non-cloned indexes, add / remove from next only.

    //Index addition can end up consuming new index leaf both in success, and
    //some exception cases (freeing partially built new tree).
    function Add(Sel: TAbSelType; var New: TMemDBIndexLeafGeneric): boolean;
    function Remove(Sel: TAbSelType; Old: TMemDBIndexLeafGeneric): boolean;

    procedure RootToNext(UseCache: boolean = false);
    procedure CommitNextToRoot(UseCache: boolean = false);
    procedure DiscardNext(UseCache: boolean = false);

    procedure PushLargeCache(Capacity: integer);
    function PopLargeCache: TMemDbNodeCache;

    property NodeCache: TMemDbNodeCache read GetNodeCache;

    property ParentIndex: TMemDbIndexGeneric read FParentIndex;
  end;

  TMemDBIndexGenericClass = class of TMemDBIndexGeneric;

  TMemDbIndexLeaf = class;
  TMemDBIndexSearchVal = class;

  TMemDBIndex = class(TMemDBIndexGeneric)
  private
    FFinalFieldOffsets: TFieldOffsets;
    FSparseFieldOffsets: TFieldOffsets;

    FFinalFastBase, FSparseFastBase: PFieldOffset;
    FFinalFastCount, FSparseFastCount: integer;
  protected
    procedure SetFinalFieldOffsets(FinalOffsets: TFieldOffsets);
    procedure SetSparseFieldOffsets(SparseOffsets: TFieldOffsets);

  public
    destructor Destroy; override;
    function Clone(const Tid: TTransactionId): TMemDBIndexGeneric; override;
    function Find(Sel: TAbSelType; SV: TMemDBIndexSearchVal): TMemDBIndexLeaf;
    function FindNear(Sel: TAbSelType; SV: TMemDbIndexSearchVal): TMemDbIndexLeaf;

    property FinalFieldOffsets: TFieldOffsets read FFinalFieldOffsets write SetFinalFieldOffsets;
    property SparseFieldOffsets: TFieldOffsets read FSparseFieldOffsets write SetSparseFieldOffsets;
    property FinalFastBase: PFieldOffset read FFinalFastBase;
    property SparseFastBase: PFieldOffset read FSparseFastBase;
    property FinalFastCount: integer read FFinalFastCount;
    property SparseFastCount: integer read FSparseFastCount;
  end;

  TMemDBIndexInternal = class(TMemDBIndexGeneric)
  end;

  TMemDBIndexLeafGeneric = class(TCowTreeItem)
  private
    FOriginalIndex: TMemDBIndexGeneric;
    FPin: Pointer; //PMemDBIndexPin;
    FRow: TObject;
{$IFOPT C+}
    FPinSet, FRowSet: boolean;
    procedure SetPin(NewPin: Pointer);
    procedure SetRow(NewRow: TObject);
{$ENDIF}
  protected
    function DupNoInit(SrcTree: TCowTree): TCowTreeItem; override;
  public
    destructor Destroy; override;
    procedure Reset(Cache: TReffedCache); override;

    procedure CopyFrom(Source: TCoWTreeItem; SrcTree: TCowTree); override;

    property OriginalIndex: TMemDbIndexGeneric read FOriginalIndex write FOriginalIndex;
{$IFOPT C+}
    property Pin: Pointer read FPin write SetPin;
    property Row: TObject read FRow write SetRow;
{$ELSE}
    property Pin: Pointer read FPin write FPin;
    property Row: TObject read FRow write FRow;
{$ENDIF}
  end;

  TMemDBIndexLeaf = class(TMemDBIndexLeafGeneric)
  public
    function Compare(Other: TCoWTreeItem;
                     AllowKeyDedupe: boolean): integer; override;
  end;

  TMemDBInternalIndexLeaf = class (TMemDBIndexLeaf)
  public
    function Compare(Other: TCoWTreeItem;
                     AllowKeyDedupe: boolean): integer; override;
  end;

  TMemDbIndexSearchVal = class(TMemDBIndexLeaf)
  public
    FFieldSearchVals: TMemDBFieldDataRecs;
    function Compare(Other: TCoWTreeItem;
                     AllowKeyDedupe: boolean): integer; override;
    procedure CopyFrom(Source: TCoWTreeItem; SrcTree: TCowTree); override;
  end;

  //FK change-list indexing.
  TMemDBRowLookasideIndexNode = class(TDuplicateValIndexNode)
  protected
    function CompareItems(OwnItem, OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer; override;
  end;

  //FK change-list indexing.
  TMemDBRowLookasideSearchVal = class(TMemDBRowLookasideIndexNode)
  private
    FFieldSearchVals: TMemDbFieldDataRecs;
  protected
    function CompareItems(OwnItem, OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer; override;
  public
    property FieldSearchVals: TMemDbFieldDataRecs read FFieldSearchVals write FFieldSearchVals;
  end;


function CompareFields(const OwnRec: TMemDbFieldDataRec; const OtherRec: TMemDbFieldDataRec): integer;

const
  S_INDEXING_INTERNAL_FIELD_TYPE_1 = 'Internal indexing error: Different field types.';
  S_INDEXING_INTERNAL_FIELD_TYPE_2 = 'Internal indexing error: Unsupported field type.';
  S_CANNOT_CLONE_CLONES = 'Cannot clone cloned indexes at the moment.';
  S_IDX_BY_CUR_NEXT = 'Access by indexes: use cur or nxt, not latest.';
  S_BAD_POS_FOR_INDEX_OP = 'Bad API position argument for index operation';
  S_NEXT_PREVIOUS_REQUIRES_CURRENT = 'Next or previous by index requires current node.';
  S_INDEX_MOD_BAD_SELECTOR = 'Index selector does not agree with state of index.';
  S_ADD_REQUIRES_NODE = 'Index addition requires a node to add, and not in some other index.';
  S_REMOVE_REQUIRES_NODE = 'Index removal requires a node to remove.';
  S_FIND_REQUIRES_SEARCHVAL = 'Index find requires search value';

implementation

uses
  MemDB2Buffered, SysUtils, MemDB2BufBase, PComp, MemDB2ObjectCaches;

{ Misc functions }

//Unfortunately no BSF / BSR ASM in 64 bit code.
function TrailingZeros64(x: UInt64): Integer;
begin
  Result := 0;

  if (x and $FFFFFFFF) = 0 then
  begin
    Inc(Result, 32);
    x := x shr 32;
  end;

  if (x and $FFFF) = 0 then
  begin
    Inc(Result, 16);
    x := x shr 16;
  end;

  if (x and $FF) = 0 then
  begin
    Inc(Result, 8);
    x := x shr 8;
  end;

  if (x and $F) = 0 then
  begin
    Inc(Result, 4);
    x := x shr 4;
  end;

  if (x and $3) = 0 then
  begin
    Inc(Result, 2);
    x := x shr 2;
  end;

  if (x and $1) = 0 then
    Inc(Result);
end;

function CompareFields(const OwnRec: TMemDbFieldDataRec; const OtherRec: TMemDbFieldDataRec): integer;
var
  OwnP, OtherP: PByte;
  OwnB, OtherB: Byte;
  Own64, Other64: UInt64;
  Cnt: Uint64;
  diff: UInt64;
  idx: Integer;
  shift: Integer;
begin
  if OwnRec.FieldType <> OtherRec.FieldType then
    raise EMemDBInternalException.Create(S_INDEXING_INTERNAL_FIELD_TYPE_1);
  if OwnRec.Null <> OtherRec.Null then
  begin
    if OwnRec.Null then
      result := 1
    else
      result := -1;
  end
  else if OwnRec.Null then
       result := 0
  else
  begin
    case OwnRec.FieldType of
      ftInteger:
        if OtherRec.i32Val > OwnRec.i32Val then
          result := 1
        else if OtherRec.i32Val < OwnRec.i32Val then
          result := -1
        else
          result := 0;
      ftCardinal:
        if OtherRec.u32Val > OwnRec.u32Val then
          result := 1
        else if OtherRec.u32Val < OwnRec.u32Val then
          result := -1
        else
          result := 0;
      ftInt64:
        if OtherRec.i64Val > OwnRec.i64Val then
          result := 1
        else if OtherRec.i64Val < OwnRec.i64Val then
          result := -1
        else
          result := 0;
      ftUint64:
        if OtherRec.u64Val > OwnRec.u64Val then
          result := 1
        else if OtherRec.u64Val < OwnRec.u64Val then
          result := -1
        else
          result := 0;
      ftUnicodeString: result := CompareStr(OtherRec.sVal, OwnRec.sVal);
      ftDouble:
      begin
        if OwnRec.dVal.IsNan then
        begin
          if OtherRec.dVal.IsNan then
            result := 0
          else
            result := -1;
        end
        else if OtherRec.dVal.IsNan then
          result := 1
        else if OtherRec.dVal > OwnRec.dVal then
          result := 1
        else if OtherRec.dVal < OwnRec.dVal then
          result := -1
        else
          result := 0;
      end;
      ftGuid: result := CompareGuids(OtherRec.gVal, OwnRec.gVal);
      ftBlob:
      begin
        if OtherRec.size > OwnRec.size then
          result := 1
        else if OtherRec.size < OwnRec.Size then
          result := -1
        else
        begin
          Assert(Assigned(OwnRec.Data) = Assigned(OtherRec.Data));
          result := 0;
          if Assigned(OwnRec.Data) then
          begin
            OwnP := OwnRec.Data;
            OtherP := OtherRec.Data;
            Cnt := OwnRec.size;
            while (result = 0) and (Cnt > 0) do
            begin
              if Cnt >= sizeof(Uint64) then
              begin
                Own64 := PUint64(OwnP)^;
                Other64 := PUint64(OtherP)^;

                diff := Own64 xor Other64;

                if diff <> 0 then
                begin
                  // Find index of first differing bit (LSB = byte 0)
                  idx := TrailingZeros64(diff);  // Delphi intrinsic
                  // Convert bit index → byte index (0..7)
                  shift := idx and not 7;  // round down to multiple of 8
                  OwnB := (Own64 shr shift) and $FF;
                  OtherB := (Other64 shr shift) and $FF;
                  if OtherB > OwnB then
                    result := 1
                  else
                    result := -1;
                end;
                Inc(OwnP, sizeof(Uint64));
                Inc(OtherP, sizeof(Uint64));
                Dec(Cnt, sizeof(Uint64));
              end
              else
              begin
                OwnB := OwnP^;
                OtherB := OtherP^;
                if OtherB > OwnB then
                  result := 1
                else if OtherB < OwnB then
                  result := -1;
                Inc(OwnP);
                Inc(OtherP);
                Dec(Cnt);
              end
            end;
          end;
        end;
      end;
    else
      raise EMemDBInternalException.Create(S_INDEXING_INTERNAL_FIELD_TYPE_2);
      result := 0;
    end;
  end;
end;

{ TMemDbNodeCacheProxy }

constructor TMemDbNodeCacheProxy.Create;
begin
  inherited;
  FNodeCache := TMemDBNodeCache.Create;
end;

destructor TMemDBNodeCacheProxy.Destroy;
begin
  FNodeCache.Free;
  inherited;
end;

procedure TMemDbNodeCacheProxy.CreateFromCache(Cache: TLSLCache);
begin
  Assert(Assigned(FNodeCache));
end;

procedure TMemDbNodeCacheProxy.Reset(Cache: TLSLCache);
begin
  Assert(Assigned(FNodeCache));
  FNodeCache.TrimForCacheCache;
end;

{ TMemDBNodeCache }

constructor TMemDBNodeCache.Create;
begin
  inherited;
  FPtrs := TList.Create;
  FPtrs.Capacity := SMALL_NODE_PIN_CACHE_SIZE;
  FPinCache :=  TMemDBIPinCache.Create;
end;

destructor TMemDBNodeCache.Destroy;
var
  i: integer;
  Node: TReffed;
begin
  if Assigned(FPtrs) then
  begin
    for i := Pred(FPtrs.Count) downto 0 do
    begin
      Node := TReffed(FPtrs[i]); //Refcounts 1 for cached objects.
      FPtrs.Delete(i);
      Node.Release;
    end;
  end;
  FPtrs.Free;
  FPinCache.Free;
  inherited;
end;

function TMemDBNodeCache.GetFromCache: TReffed;
var
  Count: integer;
begin
  Count := FPtrs.Count;
  if Count > 0 then
  begin
    Dec(Count);
    result := TReffed(FPtrs.List[Count]);
    FPtrs.Delete(Count);
  end
  else
    result := nil;
end;

function TMemDBNodeCache.PutToCache(Reffed: TReffed): boolean;
var
  Count: integer;
begin
  if Assigned(Reffed) then
  begin
    Count := FPtrs.Count;
    if Count < FPtrs.Capacity then
    begin
      FPtrs.Add(Reffed); //Add before reset so size calc is OK ...

      //Reminder. Reffed.Reset sets the refcount back to 1.
      Reffed.Reset(self);
      result := true;
    end
    else
      result := false;
  end
  else
    result := true;
end;

procedure TMemDbNodeCache.TrimForCacheCache;
var
  i: integer;
  Node: TReffed;
begin
  if Assigned(FPtrs) then
  begin
    if FPtrs.Count > SMALL_NODE_PIN_CACHE_SIZE then
    begin
      for i := Pred(FPtrs.Count) downto SMALL_NODE_PIN_CACHE_SIZE do
      begin
        Node := TReffed(FPtrs[i]); //Refcounts 1 for cached objects.
        FPtrs.Delete(i);
        Node.Release;
      end;
      Assert(FPtrs.Count = SMALL_NODE_PIN_CACHE_SIZE);
      FPtrs.Capacity := FPtrs.Count;
    end;
  end;
  TMemDBIPinCache(FPinCache).TrimForCacheCache;
end;

function TMemDBNodeCache.GetCount: integer;
begin
  result := FPtrs.Count;
end;

function TMemDBNodeCache.GetCapacity: integer;
begin
  result := FPtrs.Capacity;
end;

procedure TMemDBNodeCache.SetCapacity(Capacity: integer);
begin
  Assert(Capacity >= FPtrs.Count);
  FPtrs.Capacity := Capacity;
  (FPinCache as TMemDBIPinCache).Capacity := Capacity;
end;

{ TMemDBIndexGeneric }

constructor TMemDBIndexGeneric.Create;
begin
  inherited;
end;

procedure TMemDBIndexGeneric.CreateCachedInternals(const Tid: TTransactionId; Internal: boolean);
begin
  if Internal then
  begin
  {$IFOPT C+}
    FCacheProxy := GetCacheBlockForTid(Tid).InternalNodeCacheCache.GetFromCache as TMemDBNodeCacheProxy;
  {$ELSE}
    FCacheProxy := TMemDBNodeCacheProxy(GetCacheBlockForTid(Tid).InternalNodeCacheCache.GetFromCache);
  {$ENDIF}
  end
  else
  begin
  {$IFOPT C+}
    FCacheProxy := GetCacheBlockForTid(Tid).NodeCacheCache.GetFromCache as TMemDBNodeCacheProxy;
  {$ELSE}
    FCacheProxy := TMemDBNodeCacheProxy(GetCacheBlockForTid(Tid).NodeCacheCache.GetFromCache);
  {$ENDIF}
  end;
  if not Assigned(FCacheProxy) then
  begin
    FCacheProxy := TMemDBNodeCacheProxy.Create;
    if Internal then
      FCacheProxy.FMyCache := GetCacheBlockForTid(Tid).InternalNodeCacheCache
    else
      FCacheProxy.FMyCache := GetCacheBlockForTid(Tid).NodeCacheCache;
  end;
  FCache := FCacheProxy.NodeCache;
end;

destructor TMemDBIndexGeneric.Destroy;
begin
  FParentIndex.Release;
  FRoot.Release; //Not to cache...
  FNext.Release; //Not to cache...

  //Free the large cache, and recycle the small cache in the normal way.
  if Assigned(FStandbyCache) then
  begin
    FCache.Free;
    FCache := FStandbyCache;
    FStandbyCache := nil;
  end;
  //Cache the node cache.
  if Assigned(FCacheProxy) then
  begin
    FCacheProxy.MyCache.PutToCache(FCacheProxy);
    FCacheProxy := nil;
  end;
  FCache := nil;
  FStandbyCache.Free; //Placate claude code. Should be NIL unless internal error.
  inherited;
end;

function TMemDbIndexGeneric.Clone(const Tid: TTransactionId): TMemDBIndexGeneric;
begin
  if Assigned(FParentIndex) then
    raise EMemDBInternalException.Create(S_CANNOT_CLONE_CLONES);
  Assert(not Assigned(FParentIndex));
  //We could clone clones, but there are good reasons why we don't want to.
  result := TMemDBIndexGenericClass(self.ClassType).Create;
  with result do
  begin
    CreateCachedInternals(Tid, result is TMemDBIndexInternal);
    FParentIndex:= self.AddRef as TMemDBIndexGeneric;
    FRoot := self.FRoot.AddRef as TMemDbIndexLeaf;
    FNext := nil;
  end
end;

procedure TMemDbIndexGeneric.RootToNext(UseCache: boolean = false);
begin
  if UseCache then
    FNext.ReleaseToCache(FCache)
  else
    FNext.Release;
  FNext := FRoot.AddRef as TMemDBIndexLeaf;
end;

procedure TMemDbIndexGeneric.CommitNextToRoot(UseCache: boolean = false);
begin
  if UseCache then
    FRoot.ReleaseToCache(FCache)
  else
    FRoot.Release;
  FRoot := FNext;
  FNext := nil;
end;

procedure TMemDbIndexGeneric.DiscardNext(UseCache: boolean = false);
begin
  if UseCache then
    FNext.ReleaseToCache(FCache)
  else
    FNext.Release;
  FNext := nil;
end;

procedure TMemDbIndexGeneric.PushLargeCache(Capacity: integer);
var
  Tmp: TMemDBNodeCache;
begin
  if not Assigned(FStandbyCache) then
  begin
    Tmp := nil;
    try
      Tmp := TMemDbNodeCache.Create;
      Tmp.Capacity := Capacity;
      FStandbyCache := FCache as TMemDBNodeCache;
      FCache := tmp;
    except
      on EOutOfMemory do
        Tmp.Free;
    end;
  end;
end;

function TMemDbIndexGeneric.PopLargeCache: TMemDbNodeCache;
begin
  if Assigned(FStandbyCache) then
  begin
    result := FCache as TMemDBNodeCache;
    FCache := FStandbyCache;
    FStandbyCache := nil;
  end
  else
    result := nil;
end;

function TMemDBIndexGeneric.GetNodeCache: TMemDBNodeCache;
begin
  result := FCache as TMemDbNodeCache;
end;

function TMemDbIndexGeneric.SelToRoot(Sel: TAbSelType): TMemDBIndexLeafGeneric;
begin
  case Sel of
    abCurrent: result := FRoot;
    abNext: result := FNext;
  else
    raise EMemDBInternalException.Create(S_IDX_BY_CUR_NEXT);
  end;
end;

function TMemDbIndexGeneric.Locate(Sel: TAbSelType; Pos: TMemAPIPosition; Cur: TMemDBIndexLeafGeneric): TMemDBIndexLeafGeneric;
var
  Root: TMemDBIndexLeafGeneric;
  FoundOrigin: TChkBool;
begin
{$IFOPT C+}
  FoundOrigin := TChkBool.Create;
  result := nil;
  try
{$ENDIF}
    Root := SelToRoot(Sel);
    case Pos of
      ptFirst: result := LeftMost(Root) as TMemDbIndexLeaf;
      ptLast: result := RightMost(Root) as TMemDbIndexLeaf;
      ptNext, ptPrevious: begin
        if not Assigned(Cur) then
          raise EMemDBException.Create(S_NEXT_PREVIOUS_REQUIRES_CURRENT);
        WrCk(FoundOrigin, false);
        result := self.FindNeighbour(Root, Cur, FoundOrigin, Pos = ptPrevious) as TMemDbIndexLeaf;
        Assert(RdCk(FoundOrigin)); //Normal run-off-the end should still find what we supplied.
      end;
    else
      raise EMemDbInternalException.Create(S_BAD_POS_FOR_INDEX_OP);
    end;
{$IFOPT C+}
  finally
    FoundOrigin.Free;
  end;
{$ENDIF}
end;


function TMemDbIndexGeneric.CheckNonAliasedPresent(Sel: TAbSelType;
                                                   Node: TMemDBIndexLeafGeneric;
                                                   var FoundAlias: TMemDBIndexLeafGeneric): boolean;
var
  Root, Leaf: TMemDbIndexLeafGeneric;
begin
  FoundAlias := nil;
  Root := SelToRoot(Sel);
  Assert(Assigned(Node));
  Leaf := SearchNode(Node, Root) as TMemDBIndexLeaf;

  //Don't allow aliases. Their data may be identical, but their lifetime may not be.
  //could allow specific (local / non-local) optimizations for certain cases,
  //but that's a whole class of hard-to-repro bugs which I'd rather not deal with.
  if Assigned(Leaf) and (Leaf <> Node) then
  begin
    FoundAlias := Leaf;
    Leaf := nil;
  end;
  result := Assigned(Leaf);
end;

function TMemDbIndexGeneric.Add(Sel: TAbSelType; var New: TMemDBIndexLeafGeneric): boolean;
var
  Root, NewRoot: TMemDBIndexLeafGeneric;
  SelGood, consumed: boolean;
  h, found: TChkBool;
begin
{$IFOPT C+}
  h := TChkBool.Create;
  found := TChkBool.Create;
  result := false;
  try
{$ENDIF}
    Root := SelToRoot(Sel);
    //Selectors: abCurrent for both cloned and original indexes.
    //abNext only for non-cloned indexes.
    case Sel of
      abCurrent: SelGood := true;
      abNext: SelGood := not Assigned(FParentIndex);
    else
      SelGood := false;
    end;
    if not SelGood then
      raise EMemDBInternalException.Create(S_INDEX_MOD_BAD_SELECTOR);
    if (not Assigned(New)) or Assigned(New.FOriginalIndex) then
      raise EMemDBException.Create(S_ADD_REQUIRES_NODE);

    New.FOriginalIndex := self;
    try
      NewRoot := SearchAndInsert(New, Root, h, found, consumed) as TMemDBIndexLeaf;
    except
      //Default case is node consumed and discarded on exception,
      //which might be before or after new-tree-building-phase.
      if not Consumed then
        New.Release;
      New := nil;
      raise;
    end;
    result := not RdCk(found);
    if Result then
    begin
      Assert(Consumed);
      New := nil; //Consumed with good addition.

      //Mods are serialised. No clever interlocked roots.
      case Sel of
        abCurrent: begin
          FRoot.ReleaseToCache(FCache); FRoot := NewRoot;
        end;
        abNext: begin
          FNext.ReleaseToCache(FCache); FNext := NewRoot;
        end;
      end;
    end
    else
    begin
      Assert(not Consumed);
      New.FOriginalIndex := nil;
    end;
      //Just about the only time when we can alter node fields.
{$IFOPT C+}
  finally
    h.Free;
    found.Free;
  end;
{$ENDIF}
end;

function TMemDbIndexGeneric.Remove(Sel: TAbSelType; Old: TMemDBIndexLeafGeneric): boolean;
var
  Root, NewRoot: TMemDBIndexLeafGeneric;
  SelGood: boolean;
  h, found: TChkBool;
begin
{$IFOPT C+}
  h := TChkBool.Create;
  found := TChkBool.Create;
  result := false;
  try
{$ENDIF}
    Root := SelToRoot(Sel);
    case Sel of
      abCurrent: SelGood := Assigned(FParentIndex);
      abNext: SelGood := not Assigned(FParentIndex);
    else
      SelGood := false;
    end;
    if not SelGood then
      raise EMemDBInternalException.Create(S_INDEX_MOD_BAD_SELECTOR);
    if not Assigned(Old) then
      raise EMemDBException.Create(S_REMOVE_REQUIRES_NODE);
    NewRoot := Delete(Old, root, h, found) as TMemDBIndexLeaf;
    result := RdCk(found);
    if Result then
    begin
      //Mods are serialised. No clever interlocked roots.
      case Sel of
        abCurrent: begin
          FRoot.ReleaseToCache(FCache); FRoot := NewRoot;
        end;
        abNext: begin
          FNext.ReleaseTOCache(FCache); FNext := NewRoot;
        end;
      end;
    end;
{$IFOPT C+}
  finally
    h.Free;
    found.Free;
  end;
{$ENDIF}
end;

{ TMemDBIndex }

procedure TMemDbIndex.SetFinalFieldOffsets(FinalOffsets: TFieldOffsets);
var
  NewLen, i: integer;
  WPtr: PFieldOffset;
begin
  FFinalFieldOffsets := FinalOffsets;
  NewLen := Length(FFinalFieldOffsets);
  if NewLen <> FFinalFastCount then
  begin
    if Assigned(FFinalFastBase) then
    begin
      FreeMem(FFinalFastBase);
      FFinalFastBase := nil;
    end;
    if NewLen > 0 then
    begin
      GetMem(FFinalFastBase, NewLen * sizeof(TFieldOffset));
    end;
    FFinalFastCount := NewLen;
  end;
  WPtr := FFinalFastBase;
  for i := 0 to Pred(NewLen) do
  begin
    WPtr^ := FFinalFieldOffsets[i];
    Inc(WPtr);
  end;
end;

procedure TMemDbIndex.SetSparseFieldOffsets(SparseOffsets: TFieldOffsets);
var
  NewLen, i: integer;
  WPtr: PFieldOffset;
begin
  FSparseFieldOffsets := SparseOffsets;
  NewLen := Length(FSparseFieldOffsets);
  if NewLen <> FSparseFastCount then
  begin
    if Assigned(FSparseFastBase) then
    begin
      FreeMem(FSparseFastBase);
      FSparseFastBase := nil;
    end;
    if NewLen > 0 then
    begin
      GetMem(FSparseFastBase, NewLen * sizeof(TFieldOffset));
    end;
    FSparseFastCount := NewLen;
  end;
  WPtr := FSparseFastBase;
  for i := 0 to Pred(NewLen) do
  begin
    WPtr^ := FSparseFieldOffsets[i];
    Inc(WPtr);
  end;
end;

destructor TMemDBIndex.Destroy;
begin
  if Assigned(FFinalFastBase) then
    FreeMem(FFinalFastBase);
  if Assigned(FSparseFastBase) then
    FreeMem(FSparseFastBase);
  inherited;
end;

function TMemDBIndex.Clone(const Tid: TTransactionId): TMemDBIndexGeneric;
begin
  result := inherited;
  if Assigned(result) then
  begin
    Assert(result is TMemDBIndex);
    with result as TMemDBIndex do
    begin
      FinalFieldOffsets := self.FinalFieldOffsets;
      SparseFieldOffsets := self.SparseFieldOffsets;
    end;
  end;
end;

function TMemDbIndex.Find(Sel: TAbSelType; SV: TMemDBIndexSearchVal): TMemDBIndexLeaf;
var
  Root: TMemDBIndexLeaf;
begin
  Root := SelToRoot(Sel) as TMemDbIndexLeaf;
  if not Assigned(SV) then
    raise EMemDBException.Create(S_FIND_REQUIRES_SEARCHVAL);
  result := SearchItem(SV, Root) as TMemDbIndexLeaf;
end;

function TMemDBIndex.FindNear(Sel: TAbSelType; SV: TMemDbIndexSearchVal): TMemDbIndexLeaf;
var
  Root: TMemDBIndexLeaf;
begin
  Root := SelToRoot(Sel) as TMemDbIndexLeaf;
  if not Assigned(SV) then
    raise EMemDBException.Create(S_FIND_REQUIRES_SEARCHVAL);
  result := SearchNearItem(SV, Root) as TMemDbIndexLeaf;
end;

{ TMemDbIndexLeafGeneric }

destructor TMemDBIndexLeafGeneric.Destroy;
begin
  Assert(Assigned(self.FPin) = Assigned(self.FRow));
{$IFOPT C+}
  if Assigned(FPin) then
    (FRow as TMemDBRow).UnpinFromIndex(self, nil);
{$ELSE}
  if Assigned(FPin) then
    TMemDBRow(FRow).UnpinFromIndex(self, nil);
{$ENDIF}
  inherited;
end;

procedure TMemDBIndexLeafGeneric.Reset(Cache: TReffedCache);
var
  NCache: TMemDBNodeCache;
  PCache: TMemDBIPinCache;
begin
  Assert(Assigned(self.FPin) = Assigned(self.FRow));
  Assert(Assigned(Cache));
{$IFOPT C+}
  NCache := Cache as TMemDbNodeCache;
  PCache := NCache.PinCache as TMemDBIPinCache;
{$ELSE}
  NCache := TMemDBNodeCache(Cache);
  PCache := TMemDBIPinCache(NCache.PinCache);
{$ENDIF}
{$IFOPT C+}
  if Assigned(FPin) then
    (FRow as TMemDBRow).UnpinFromIndex(self, PCache);
{$ELSE}
  if Assigned(FPin) then
    TMemDBRow(FRow).UnpinFromIndex(self, PCache);
{$ENDIF}
  FOriginalIndex := nil;
  FPin := nil;
  FRow := nil;
{$IFOPT C+}
  FPinSet := false;
  FRowSet := false;
{$ENDIF}
  inherited;
end;

function TMemDBIndexLeafGeneric.DupNoInit(SrcTree: TCowTree): TCowTreeItem;

begin
  result := inherited;
{$IFOPT C+}
  TMemDBIndexLeafGeneric(result).FOriginalIndex := SrcTree as TMemDbIndexGeneric;
{$ELSE}
  TMemDBIndexLeafGeneric(result).FOriginalIndex := TMemDBIndexGeneric(SrcTree);
{$ENDIF}
end;

{$IFOPT C+}
procedure TMemDBIndexLeafGeneric.SetPin(NewPin: pointer);
begin
  Assert(not FPinSet);
  FPinSet := true;
  FPin := NewPin;
end;

procedure TMemDBIndexLeafGeneric.SetRow(NewRow: TObject);
begin
  Assert(not FRowSet);
  FRowSet := true;
  FRow := NewRow;
end;
{$ENDIF}

procedure TMemDBIndexLeafGeneric.CopyFrom(Source: TCoWTreeItem; SrcTree: TCowTree);
var
  SL: TMemDbIndexLeafGeneric;
{$IFOPT C+}
  SameFamily: boolean;
{$ENDIF}
  IndexCheck: TMemDBIndexGeneric;
  NCache: TMemDBNodeCache;
  PCache: TMemDBIPinCache;
begin
  Assert(Assigned(Source) and (Source.ClassType = Self.ClassType));
  SL := TMemDBIndexLeafGeneric(Source);
  //Leave FOriginalIndex as set in my node: nodes immutable,
  //and the new copy we're creating is in the New (changed) index.

  //As we're a newer node, we check in the same family,
  //we might be in a clone, or might be in same index as source
  //but source will never be in a clone of our index.
{$IFOPT C+}
  SameFamily := false;
  IndexCheck := FOriginalIndex;
  Assert(Assigned(IndexCheck));
  while (not SameFamily) and Assigned(IndexCheck) do
  begin
    SameFamily := IndexCheck = SL.FOriginalIndex;
    IndexCheck := IndexCheck.FParentIndex;
  end;
  Assert(SameFamily);
{$ENDIF}
{$IFOPT C+}
  IndexCheck := SrcTree as TMemDBIndexGeneric;
  NCache := IndexCheck.FCache as TMemDbNodeCache;
  if Assigned(NCache) then
    PCache := NCache.PinCache as TMemDBIPinCache
  else
    PCache := nil;
  (SL.Row as TMemDBRow).DupIndexPin(SL, self, PCache);
{$ELSE}
  IndexCheck := TMemDbIndexGeneric(SrcTree);
  NCache := TMemDBNodeCache(IndexCheck.FCache);
  if Assigned(NCache) then
    PCache := TMemDBIPinCache(NCache.PinCache)
  else
    PCache := nil;
  TMemDBRow(SL.Row).DupIndexPin(SL, self, PCache);
{$ENDIF}
  //Now we need a key de-dupe which is invariant even when we copy nodes,
  //otherwise very bad things happen...
  Assert(PMemDBIndexPin(self.FPin).PinnedItem = PMemDBIndexPin(SL.FPin).PinnedItem);
end;

{ TMemDbIndexLeaf }

function TMemDBIndexLeaf.Compare(Other: TCoWTreeItem;
                 AllowKeyDedupe: boolean): integer;
var
  OtherLeaf: TMemDBIndexLeaf;
  POwnOffset, POtherOffset: PFieldOffset;
  OwnOffsetCount, OtherOffsetCount: integer;
  OwnFields, OtherFields: TMemRowFields;
  ff: integer;
  OwnField, OtherField: TMemDBStreamable;
  OwnFieldData, OtherFieldData: TMemFieldData;
  OrigIndex, OtherOrigIndex: TMemDBIndex;
begin
{$IFOPT C+}
  OtherLeaf := Other as TMemDbIndexLeaf;;
{$ELSE}
  OtherLeaf := TMemDbIndexLeaf(Other);
{$ENDIF}
  Assert(Assigned(OtherLeaf));
  //Let's assume not putting deleted items in index.
  Assert(AssignedNotsentinel(FPin));
  Assert(AssignedNotSentinel(OtherLeaf.FPin));
{$IFOPT C+}
  Assert(TObject(FPin) is PMemDBIndexPin);
  Assert(TObject(OtherLeaf.FPin) is PMemDBIndexPin);

  OwnFields := PMemDBIndexPin(self.Pin).PinnedItem as TMemRowFields;
  OtherFields := PMemDBIndexPin(OtherLeaf.Pin).PinnedItem as TMemRowFields;
{$ELSE}
  OwnFields := TMemRowFields(PMemDBIndexPin(self.Pin).PinnedItem);
  OtherFields := TMemRowFields(PMemDBIndexPin(OtherLeaf.Pin).PinnedItem);
{$ENDIF}
{$IFOPT C+}
  OrigIndex := FOriginalIndex as TMemDbIndex;
  OtherOrigIndex := OtherLeaf.FOriginalIndex as TMemDbIndex;
{$ELSE}
  OrigIndex := TMemDbIndex(FOriginalIndex);
  OtherOrigIndex := TMemDbIndex(OtherLeaf.FOriginalIndex);
{$ENDIF}
  if OwnFields.Sparse then
  begin
    POwnOffset := OrigIndex.SparseFastBase;
    OwnOffsetCount := OrigIndex.SparseFastCount;
  end
  else
  begin
    POwnOffset := OrigIndex.FinalFastBase;
    OwnOffsetCount := OrigIndex.FinalFastCount;
  end;
  if OtherFields.Sparse then
  begin
    POtherOffset := OtherOrigIndex.SparseFastBase;
    OtherOffsetCount := OtherOrigIndex.SparseFastCount;
  end
  else
  begin
    POtherOffset := OtherOrigIndex.FinalFastBase;
    OtherOffsetCount := OtherOrigIndex.FinalFastCount;
  end;

  Assert(OwnOffsetCount = OtherOffsetCount);
  ff := 0;
  result := 0;
  while (result = 0) and (ff < OwnOffsetCount) do
  begin
    OwnField := OwnFields[POwnOffset^];
    OtherField := OtherFields[POtherOffset^];
    Assert(AssignedNotSentinel(OwnField));
    Assert(AssignedNotSentinel(OtherField));
{$IFOPT C+}
    OwnFieldData := OwnField as TMemFieldData;
    OtherFieldData := OtherField as TMemFieldData;
{$ELSE}
    OwnFieldData := TMemFieldData(OwnField);
    OtherFieldData := TMemFieldData(OtherField);
{$ENDIF}
    result := CompareFields(OwnFieldData.FDataRec,
                            OtherFieldData.FDataRec);
    Inc(ff);
    Inc(POwnOffset);
    Inc(POtherOffset);
  end;
  if (result = 0) and AllowKeyDedupe then
  begin
    //Similar to internal index, use RowID to ensure a stable sort even when
    //pinned data items change.
{$IFOPT C+}
    result := CompareGuids((OtherLeaf.Row as TMemDBRow).RowId,
                           (self.Row as TMemDBRow).RowId);
{$ELSE}
  result := CompareGuids(TMemDBRow(OtherLeaf.Row).RowId,
                         TMemDBRow(self.Row).RowId);
{$ENDIF}
  end;
end;

{ TMemDbInternalIndexLeaf }

function TMemDBInternalIndexLeaf.Compare(Other: TCoWTreeItem;
                 AllowKeyDedupe: boolean): integer;
var
  OtherLeaf: TMemDBInternalIndexLeaf;
begin
  //OK, we now need to de-dupe the rows in a way which is stable,
  //such that if we mod / unpin / repin the comparison does not
  //change.
{$IFOPT C+}
  OtherLeaf := Other as TMemDbInternalIndexLeaf;
  Assert(AllowKeyDedupe);
  result := CompareGuids((OtherLeaf.Row as TMemDBRow).RowId,
                         (self.Row as TMemDBRow).RowId);
{$ELSE}
  OtherLeaf := TMemDbInternalIndexLeaf(Other);
  result := CompareGuids(TMemDBRow(OtherLeaf.Row).RowId,
                         TMemDBRow(self.Row).RowId);
{$ENDIF}
end;

{ TMemDBIndexSearchVal }

function TMemDBIndexSearchVal.Compare(Other: TCoWTreeItem;
                 AllowKeyDedupe: boolean): integer;
var
  OtherLeaf: TMemDBIndexLeaf;
  POtherOffset: PFieldOffset;
  OtherOffsetCount: integer;
  OtherFields: TMemRowFields;
  ff: integer;
  OtherField: TMemDBStreamable;
  OtherOrigIndex: TMemDBIndex;

begin
  OtherLeaf := TMemDbIndexLeaf(Other);
  Assert(Assigned(OtherLeaf));
  //Let's assume not putting deleted items in index.
  Assert(not Assigned(FPin));
  Assert(not Assigned(FOriginalIndex));
  Assert(AssignedNotSentinel(OtherLeaf.FPin));
{$IFOPT C+}
  Assert(TObject(OtherLeaf.FPin) is PMemDBIndexPin);

  OtherFields := PMemDBIndexPin(OtherLeaf.Pin).PinnedItem as TMemRowFields;
{$ELSE}
  OtherFields := TMemRowFields(PMemDBIndexPin(OtherLeaf.Pin).PinnedItem);
{$ENDIF}
{$IFOPT C+}
  OtherOrigIndex := OtherLeaf.FOriginalIndex as TMemDBIndex;
{$ELSE}
  OtherOrigIndex := TMemDBIndex(OtherLeaf.FOriginalIndex);
{$ENDIF}
  //Own offsets just the index ff.
  if OtherFields.Sparse then
  begin
    POtherOffset := OtherOrigIndex.SparseFastBase;
    OtherOffsetCount := OtherOrigIndex.SparseFastCount;
  end
  else
  begin
    POtherOffset := OtherOrigIndex.FinalFastBase;
    OtherOffsetCount := OtherOrigIndex.FinalFastCount;
  end;

  Assert(Length(FFieldSearchVals) = OtherOffsetCount);
  ff := 0;
  result := 0;
  while (result = 0) and (ff < Length(FFieldSearchVals)) do
  begin
    OtherField := OtherFields[POtherOffset^];
    Assert(AssignedNotSentinel(OtherField));
{$IFOPT C+}
    result := CompareFields(FFieldSearchVals[ff],
                            (OtherField as TMemFieldData).FDataRec);
{$ELSE}
    result := CompareFields(FFieldSearchVals[ff],
                            TMemFieldData(OtherField).FDataRec);
{$ENDIF}
    Inc(ff);
    Inc(POtherOffset);
  end;
  Assert(not AllowKeyDedupe);
end;

procedure TMemDbIndexSearchVal.CopyFrom(Source: TCoWTreeItem; SrcTree: TCowTree);
begin
  Assert(false);
end;

{ TMemDBRowLookasideIndexNode}

function TMemDBRowLookasideIndexNode.CompareItems(OwnItem: TObject; OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer;
var
  OwnRow, OtherRow: TMemDbRow;
  OwnS, OtherS: TMemDBStreamable;
  OwnFields, OtherFields: TMemRowFields;
  OwnField, OtherField: TMemDBStreamable;
  ff, FieldCount: integer;
  PMeta: PMemDBFKMeta;

begin
  Assert(Assigned(OwnItem));
  Assert(Assigned(OtherItem));
  Assert(OwnItem is TMemDBRow);
  Assert(OtherItem is TMemDBRow);

{$IFOPT C+}
  OwnRow := OwnItem as TMemDBRow;
  OtherRow := OtherItem as TMemDbRow;
{$ELSE}
  OwnRow := TMemDBRow(OwnItem);
  OtherRow := TMemDBRow(OtherItem);
{$ENDIF}

  PMeta := PMemDBFKMeta(IndexTag);
  OwnS := OwnRow.GetNext(PMeta.Tid);
  OtherS := OtherRow.GetNext(PMeta.Tid);

  Assert(AssignedNotSentinel(OwnS));
  Assert(AssignedNotSentinel(OtherS));

  OwnFields := OwnS as TMemRowFields;
  OtherFields := OtherS as TMemRowFields;

  //Field offsets.
  //We can get here in various change situations, but not when the fields are sparse.
  Assert(not OwnFields.Sparse);
  Assert(not OtherFields.Sparse);

  Assert(FieldOffsetsSame(PMeta.FieldDefsReferredAbsIdx,
    PMeta.IndexReferred.FinalFieldOffsets));

  FieldCount := Length(PMeta.IndexReferred.FinalFieldOffsets);
  Assert(FieldCount > 0);

  result := 0;
  ff := 0;
  while (result = 0) and (ff < FieldCount) do
  begin
    OwnField := OwnFields.Items[PMeta.IndexReferred.FinalFieldOffsets[ff]];
    OtherField := OtherFields.Items[PMeta.IndexReferred.FinalFieldOffsets[ff]];
    Assert(not (OwnField is TMemDeleteSentinel));
    Assert(not (OtherField is TMemDeleteSentinel));
{$IFOPT C+}
    result := CompareFields((OwnField as TMemFieldData).FDataRec,
                            (OtherField as TMemFieldData).FDataRec);
{$ELSE}
    result := CompareFields(TMemFieldData(OwnField).FDataRec,
                            TMemFieldData(OtherField).FDataRec);
{$ENDIF}
    Inc(ff);
  end;
end;

{ TMemDBRowLookasideSearchVal }

function TMemDBRowLookasideSearchVal.CompareItems(OwnItem: TObject; OtherItem: TObject; IndexTag: TTagType; OtherNode: TIndexNode): integer;
var
  OtherS: TMemDBStreamable;
  OtherFieldList: TMemRowFields;
  OtherRow: TMemDbRow;
  OtherField: TMemDBStreamable;
  ff, FieldCount: integer;
  PMeta: PMemDBFKMeta;

begin
  Assert(not Assigned(OwnItem));
  Assert(Assigned(OtherItem));
  Assert(OtherItem is TMemDBRow);

{$IFOPT C+}
  OtherRow := OtherItem as TMemDbRow;
{$ELSE}
  OtherRow := TMemDBRow(OtherItem);
{$ENDIF}

  PMeta := PMemDBFKMeta(IndexTag);
  OtherS := OtherRow.GetNext(PMeta.Tid);

  Assert(AssignedNotSentinel(OtherS));

  OtherFieldList := OtherS as TMemRowFields;

  //Field offsets.
  //We can get here in various change situations, but not when the fields are sparse.
  Assert(not OtherFieldList.Sparse);

  Assert(FieldOffsetsSame(PMeta.FieldDefsReferredAbsIdx,
    PMeta.IndexReferred.FinalFieldOffsets));

  FieldCount := Length(PMeta.IndexReferred.FinalFieldOffsets);
  Assert(FieldCount > 0);
  Assert(FieldCount = Length(FFieldSearchVals));

  result := 0;
  ff := 0;
  while (result = 0) and (ff < FieldCount) do
  begin
    OtherField := OtherFieldList.Items[PMeta.IndexReferred.FinalFieldOffsets[ff]];
    Assert(not (OtherField is TMemDeleteSentinel));
{$IFOPT C+}
    result := CompareFields(FFieldSearchVals[ff],
                            (OtherField as TMemFieldData).FDataRec);
{$ELSE}
    result := CompareFields(FFieldSearchVals[ff],
                            TMemFieldData(OtherField).FDataRec);
{$ENDIF}
    Inc(ff);
  end;
end;


end.
