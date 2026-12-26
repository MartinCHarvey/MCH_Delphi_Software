unit SQL92Data;

{

Copyright © 2026 Martin Harvey <martin_c_harvey@hotmail.com>

Permission is hereby granted, free of charge, to any person obtaining a copy of
this software and associated documentation files (the “Software”), to deal in
the Software without restriction, including without limitation the rights to
use, copy, modify, merge, publish, distribute, sublicense, and/or sell copies
of the Software, and to permit persons to whom the Software is furnished to do
so, subject to the following conditions:

The above copyright notice and this permission notice shall be included in
all copies or substantial portions of the Software.

THE SOFTWARE IS PROVIDED “AS IS”, WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING
FROM, OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS
IN THE SOFTWARE.

}

interface

uses
{$IFDEF USE_TRACKABLES}
  Trackables,
{$ENDIF}
  Reffed,
  SysUtils,
  Classes,
  MemDB2API, MemDB2Streamable, MemDB2Buffered;

type
  ESQLSynException = class(Exception)
  private
    FLine: integer;
    FCol: integer;
    FN1, FN2: TObject;
  public
    constructor CreateCtxt(const S:string; N1, N2: TObject);
    property N1: TObject read FN1;
    property N2: TObject read FN2;
    property Line: integer read FLine;
    property Col: integer read FCol;
  end;

  ESqlSynInternalException = class(ESqlSynException)
    //These should never happen.
  end;

  ESqlSynNotSupportedException = class(ESqlSynException)
    //Can be configured to just be warnings.
  end;

  TSqlEvalMode = (
    sevDefault, //Whatever you'd normally expect: Statement execution, Expression evaluation.
    sevResolveCatalogObjects,
    sevSelectListDetermineColumns,
    sevEvalWherePredicate //Specific mode for select where, as opposed to join on?
  );
  //NIL eval context implies default execution mode.

  TSqlEvalPopulateMode = (
    epmSchemaBasedName
  );

  TSqlSymTab = class;
  TSqlVal = class;
  TSqlValList = array of TSqlVal;
  TSqlSymEntry = class;

  TSqlCursors = array of integer;

{$IFDEF USE_TRACKABLES}
  TSqlEvalContext = class(TTrackable)
{$ELSE}
  TSqlEvalContext = class
{$ENDIF}
  public
    //Destructor does not need to release anything,
    //EvalContext does not own any objects, unlike symtabs.
    EvalMode: TSqlEvalMode;
    StmtLocalSymTab: TSqlSymTab;
    StmtInputs: TSqlValList;
    StmtResult: TSqlVal;
    //Used when resolving catalog names to overcome
    //schema / ctalog etc lookup ambiguities.
    //TODO - Handle catalog / correlation name conflicts correctly.
    ResolvedSymEnt: TSqlSymEntry;
    //Used when evaluating predicates.
    QueryCursors: TSqlCursors;
  end;

  //Expect some level of coercion allowed between literal types, and
  //general types, but we'll get there in a bit.
  //This is what you'd expect a basic language type to be.

  TSQLGeneralType = (
    //TODO - Null,
    sgtExactNumeric,
    sgtApproxNumeric,
    sgtNatString,
    sgtString,
    sgtBitString,
    sgtHexString,
    sgtDate,
    sgtTime,
    sgtTimestamp,
    sgtInterval,
    sgtRelation, { Returns something relation-like.
                   Perhaps return for both rVal constructors as tVal constructors? }
    sgtTruthValue,
    sgtDomain    { With further type checking either by name or structure... }
  );

  TSqlSynTruth = (
    tvtFalse,
    tvtTrue,
    tvtUnknown );

  TSqlRelation = class;

  TSqlValData = record
    StrData: string;
  case FValType: TSqlGeneralType of
    //TODO With integer scaling, domains we will need something more fancy here,
    //but this will do for now.
    sgtExactNumeric: (ExactVal: int64);
    sgtApproxNumeric: (ApproxVal: double);
    sgtNatString, sgtString, sgtBitString, sgtHexString: ();
    sgtDate, sgtTime, sgtTimestamp: (TimeVal: TDateTime);
    sgtInterval: (); //TODO.
    sgtRelation: (Relation: TSqlRelation);
    sgtTruthValue: (TruthVal: TSqlSynTruth);
    sgtDomain: (); //TODO.
  end;

{$IFDEF USE_TRACKABLES}
  TSqlVal = class(TTrackedReffed)
{$ELSE}
  TSqlVal = class(TReffed)
{$ENDIF}
  private
    FValData: TSqlValData;
  protected
    function GetValType: TSqlGeneralType;
    procedure SetValType(ValType: TSqlGeneralType);
    function GetExactVal: int64;
    procedure SetExactVal(Val: int64);
    function GetApproxVal: double;
    procedure SetApproxVal(Val: double);
    function GetStrVal: string;
    procedure SetStrVal(Val: string);
    function GetDateTimeVal: TDateTime;
    procedure SetDateTimeVal(Val: TDateTime);
    function GetRelation: TSqlRelation;
    procedure SetRelation(Val: TSqlRelation);
    function GetTruthVal: TSqlSynTruth;
    procedure SetTruthVal(Val: TSqlSynTruth);
  public
    class function MakeFromRelation(R: TSqlRelation): TSqlVal;
    class function VToR(V: TSqlVal): TSqlRelation;
    destructor Destroy; override;
    property ValType: TSqlGeneralType read GetValType write SetValType;
    property ExactVal: int64 read GetExactVal write SetExactVal;
    property ApproxVal: double read GetApproxVal write SetApproxVal;
    property StrVal: string read GetStrVal write SetStrVal;
    property TimeVal: TDateTime read GetDateTimeVal write SetDateTimeVal;
    property Relation: TSqlRelation read GetRelation write SetRelation;
    property TruthVal: TSqlSynTruth read GetTruthVal write SetTruthVal;
  end;

  //The way I am doing relations here is pretty "dumb-ass" and
  //simple, ie, explicitly represented. It's more important at the moment
  //to have something that works, albeit slowly, rather than
  //have the worlds most complicated nested-iterator structure which
  //then proves to be a nightmare to debug.

  TSqlRelationResolve = (
    srrCalculated,
    srrBaseTableField,
    srrContainedCol
  );

  TSqlRelationColDef = record
    Name: string;
    BaseFieldName: string; //Only srrBaseTableField: MemDB2 has both name and col offset.
    case Resolve: TSqlRelationResolve of
    srrBaseTableField : (
      BaseFieldOffset: integer; );
    srrContainedCol: (
      ContainedRelationOffset: integer;
      ContainedColOffset: integer; );
        //RowIdx := FContainedRows[InIdx].RowIndexes[ContainedRelationOffset];
        //ContainedRelations[ContainedRelationOffset]
        //".Rows[RowIdx][ContainedColOffset]" ...
    srrCalculated: (
      CalcColOffset: integer; ); //FCalculatedRows[RowIdx].RowStruct.Vals[ColOffset];
  end;
  TSqlRelationColDefs = array of TSQLRelationColDef;

  TSQLCalcRowStruct = record
    Vals: TSqlValList;  // Values, one per field.
  end;
  PSQLCalcRowStruct = ^TSqlCalcRowStruct;

  TSqlContainedRowStruct = record
    RowIndexes: array of integer; //Row mapping, one per contained relation.
  end;
  PSQLContainedRowStruct = ^TSQLContainedRowStruct;

  PSqlBaseRowStruct = TMemStreamableList;

{$IFDEF USE_TRACKABLES}
  TSqlRelation = class(TTrackedReffed)
{$ELSE}
  TSqlRelation = class(TReffed)
{$ENDIF}
  protected
    FColDefs: TSqlRelationColDefs;
    FContainedRelations: TSqlValList;
    FCalculatedRows: TList; //TSQLCalcRowStruct
    FContainedRows: TList; //TSqlContainedRowStruct
    FBaseTableRows: TList; //TSqlBaseRowStruct

    function GetRowCount: integer;
    function GetColCount: integer;
    function GetColumn(i: integer): TSqlRelationColDef;

{  TODO - perhaps inefficient, and selects / joins generally operate on rows?
   function GetCell(Row, Col: integer): TSqlVal; overload;
   function GetCell(Row, Col: string): TSqlVal; overload;
   procedure SetCell(Row, Col: integer; Cell: TSqlVal); overload;
   procedure SetCell(Row, Col: string; Cell: TSqlVal); overload;
}
  public
    constructor Create;
    destructor Destroy; override;

    function CanCoerceToVal: boolean;
    function CoercedVal: TSqlVal;
    class function FromVal(Val: TSqlVal): TSqlRelation;

    class function TableIdentToRelation(T: TObject; TableName: string): TSqlRelation;
    class function RenamedColumns(V: TSqlVal; Cols: TStringList): TSqlVal;

    property RowCount: integer read GetRowCount;
    property ColCount: integer read GetColCount;

    function ColumnByName(Name: string; var i: integer): boolean;
    property Columns[i: integer]:TSqlRelationColDef read GetColumn;
{  TODO - perhaps inefficient, and selects / joins generally operate on rows?
    property Cells[Row: integer; Col: integer] read GetCell write SetCell;
    property Cells[Row: integer; Col: string] read GetCell write SetCell;
}
  end;


  //TODO - SymTabs etc need to deal with persistent schema etc,
  //but for the moment, we'll just do it fly-by-night.
  //e.g. Catalog objects with possibly no underlying syntax?

  //TODO - Some of these are catalog objects, and some arent ...
  TSqlSymTabType = (stttTopLevel,
                    stttSchema,
                    stttModule,
                    stttQueryLocal);
                    //TODO - Temporary / query bound SymTabs.

  TSqlSymEntryType = (
                    //Catalog objects.
                    sttSchema,
                    sttModule, //Not used until module transplants.
                    sttTable,
                    sttView,
                    sttDomain,
                    //Column references
                    sttColRef,
                    //Correlations for existing objects
                    sttValCorrelation, //Some value given a name
                    sttColRefCorrelation //TODO - remove?

                    //TODO - these are a bit more tricky.
                    //sttLocalConstraint,
                    //sttFKConstraint

                    //TODO - Temporary / query bound SymTabs.
                    //TODO - column reference etc sym entries?
                    );

  TEntryTypeStr = array[TSqlSymEntryType] of string;

{$IFDEF USE_TRACKABLES}
  TSqlSymEntry = class(TTrackedReffed)
{$ELSE}
  TSqlSymEntry = class(TReffed)
{$ENDIF}
  private
    FName: string;
    FEntryType: TSqlSymEntryType;
    FContainerTab, FTab: TReffed;
    FVal: TSqlVal;
    FNode: TObject;
  public
    destructor Destroy; override;

    property Name: string read FName;
    property EntryType: TSqlSymEntryType read FEntryType;
    property ContainerTab: TReffed read FContainerTab;
    property Tab: TReffed read FTab write FTab;
    property Val: TSQLVal read FVal write FVal;
    property Node: TObject read FNode;
  end;

  //TODO - Using one namespace for all object types.
  //strictly speaking they should be distinct per type of object.

  //TODO - Bit more thinking on when we can have SymTab with node or
  //node without SymTab.

  TLookupMethod = reference to function (ST: TSqlSymTab; Name: string): TSqlSymEntry;

{$IFDEF USE_TRACKABLES}
  TSqlSymTab = class(TTrackedReffed)
{$ELSE}
  TSqlSymTab = class(TReffed)
{$ENDIF}
  private
    FSymTabName: string;
    FTabType: TSqlSymTabType;
    FParentTab: TSqlSymTab;
    FSyms: TStringList;
    FOwnerNode: TObject; //TSqlSynNode.
  protected
    function DoAscending(Name: string; Func: TLookupMethod; var FoundTab: TSqlSymTab): TSqlSymEntry;
    class function SLookup(ST: TSqlSymTab; Name: string): TSqlSymEntry;
    class function SLookupQualified(ST: TSqlSymTab; Name: string): TSqlSymEntry;
  public
    constructor Create;
    destructor Destroy; override;

    procedure Insert(Name: string;
                     EntryType: TSqlSymEntryType;
                     Tab: TReffed;
                     Node: TObject;
                     Val: TReffed);

    function AscendingLookup(Name: string; var FoundTab: TSqlSymTab): TSqlSymEntry; overload;
    function AscendingLookup(Name: string): TSqlSymEntry; overload;
    function AscendingLookupQualified(Name: string; var FoundTab: TSqlSymTab): TSqlSymEntry; overload;
    function AscendingLookupQualified(Name: string): TSqlSymEntry; overload;

    class function NameIsQualified(Name: string): boolean;

    function Lookup(Name: string): TSqlSymEntry;
    function LookupQualified(Name: string): TSqlSymEntry;

    function FindByTab(Tab: TReffed; var i: integer): TSqlSYmEntry;
    function FindByVal(Val: TReffed; var i: integer): TSqlSymEntry;
    function FindByNode(Node: TObject; var i: integer): TSqlSymEntry;
    function FindByRelation(Relation: TSqlRelation; var i: integer): TSqlSymEntry;

    function EntryToQualified(Entry: TSqlSymEntry): string;
    function NameToQualified(Name: string): string;
    function ByIndex(Idx: integer): TSqlSymEntry;
    procedure Delete(Name: string);
    function Count: integer;

    //TODO - Sequential lookup from inner contexts to outer
    //contexts.

    //TODO - column references, query symtabs have no name,
    //so can't "to qualified them" or look them up from the top.

    property OwnerNode:TObject read FOwnerNode write FOwnerNode;
    //I need my own name if I am a module, schema etc.
    property SymTabName: string read FSymTabName write FSymTabName;
    property SymTabType: TSqlSymTabType read FTabType write FTabType;
    property ParentTab: TSqlSymTab read FParentTab write FParentTab;
  end;

  TMemAPITablePtrAccess = class(TMemAPITidLocalHinted)
  private
    FCursor: TMemDBCursor;
  protected
    function FirstRowFields: TMemStreamableList;
    function NextRowFields: TMemStreamableList;
  public
    destructor Destroy; override;
  end;

const
  S_SYMTAB_DUP_NAME = 'Symbol table insert: duplicate name';
  S_SYMTAB_CONFLICTS_WITH = ' conflicts with existing ';

  EntryTypeStr: TEntryTypeStr = ('Schema',
                    'Module', //Not used until module transplants.
                    'Table',
                    'View',
                    'Domain',
                    'Column reference',
                    'Value correlation',
                    'Column reference correlation'
                    );

  procedure AppendVal(var L: TSqlValList; V: TSqlVal);
  procedure ClearValList(var L: TSqlValList);
  function InValListI(const L: TSqlValList; V: TSqlVal; var Idx: integer): boolean;
  function InValList(const L: TSqlValList; V: TSqlVal): boolean;

  function NullOrDefaultEval(C: TSqlEvalContext): boolean;

implementation

uses
  Sql92Nodes, MemDB2Misc, MemDB2;

const
  S_SYMTAB_NOT_FOUND = 'Symbol table delete: not found';
  S_SYMTAB_ZLEN_NAME = 'Symbol for insert, delete or lookup is empty';
  S_SYMTAB_INS_QUAL_NAME = 'Symbol table insert: Qualified names not allowed.';
  S_SYMTAB_NEED_UNQUALIFIED_NAME = 'Need unqualified name for qualified resolution: ';
  S_VALUE_NOT_A_RELATION = 'SQLValue not a relation';
  S_NO_FIELD_INFO_BUILDING_RELATION = 'No field info building SQL relation: ';
  S_FIELD_NAME_BUILDING_RELATION = 'Bad field name building relation: ';
  S_COL_DEF_OOR = 'Column definition index out of range.';
  S_CONTEXT_REC_WRONG_MODE = 'SQL evaluation context, wrong mode.';
  S_RENAME_COLS_NULL_INPUT = 'Rename columns: null input.';
  S_RENAME_COLS_INCONSISTENT_COUNT = 'Rename columns: inconsitent column count';
  S_RENAME_BAD_COL_NAME = 'Rename columns: bad column name';
  S_WRONG_ACCESSOR_FOR_TYPE = 'Wrong SQL val accessor for type: ';

{ Misc functions }

function NullOrDefaultEval(C: TSqlEvalContext): boolean;
begin
  result := (not Assigned(C)) or (C.EvalMode = sevDefault);
end;

procedure AppendVal(var L: TSqlValList; V: TSqlVal);
var
  i: integer;
begin
  i := Length(L);
  SetLength(L, Succ(i));
  L[i] := V;
end;

procedure ClearValList(var L: TSqlValList);
var
  i: integer;
begin
  for i := Low(L) to High(L) do
    L[i].Release;
  SetLength(L, 0);
end;

function InValListI(const L: TSqlValList; V: TSqlVal; var Idx: integer): boolean;
var
  i: integer;
begin
  for i := Low(L) to High(L) do
  begin
    if L[i] = V then
    begin
      Idx := i;
      result := true;
      exit;
    end;
  end;
  Idx := -1;
  result := false;
end;

function InValList(const L: TSqlValList; V: TSqlVal): boolean;
var
  tmp: integer;
begin
  result := InValListI(L, V, tmp);
end;

{ ESQLSynException }

constructor ESQLSynException.CreateCtxt(const S:string; N1, N2: TObject);
begin
  inherited Create(S);
  FN1 := N1;
  FN2 := N2;
  if Assigned(N1) and (N1 is TSqlSynNode) then
  begin
    FLine := (N1 as TSqlSynNode).Line;
    FCol := (N1 as TSqlSynNode).Col;
  end;
end;

{ TSqlSymEntry }

destructor TSqlSymEntry.Destroy;
begin
  FContainerTab := nil;
  FTab.Release;
  FVal.Release;
  inherited;
end;

{ TSqlSymTab }

constructor TSqlSymTab.Create;
begin
  inherited;
  FSyms := TStringList.Create;
  FSyms.Sorted := true;
end;

destructor TSqlSymTab.Destroy;
var
  i: integer;
begin
  for i := 0 to Pred(FSyms.Count) do
    (FSyms.Objects[i] as TSqlSymEntry).Release;
  FSyms.Free;
  if Assigned(FOwnerNode) and ((FOwnerNode as TSqlSynNode).SymTab = self) then
    (FOwnerNode as TSqlSynNode).SymTab := nil;
  inherited;
end;

procedure TSqlSymTab.Insert(Name: string;
                            EntryType: TSqlSymEntryType;
                            Tab: TReffed;
                            Node: TObject;
                            Val: TReffed);
var
  Ent: TSqlSymEntry;
begin
  if Length(Name) = 0 then
    raise ESqlSynException.Create(S_SYMTAB_ZLEN_NAME);
  if Pos('.', Name) > 0 then
    raise ESqlSynException.Create(S_SYMTAB_INS_QUAL_NAME);
  Ent := Lookup(Name);
  if Assigned(Ent) then
  begin
    raise ESQLSynException.CreateCtxt(S_SYMTAB_DUP_NAME + Name + ' ' +
                            EntryTypeStr[EntryType] +
                            S_SYMTAB_CONFLICTS_WITH +
                            EntryTypeStr[Ent.EntryType],
                            Node, nil);
  end;

  Ent := TSqlSymEntry.Create;
  Ent.FName := Name;
  Ent.FEntryType := EntryType;
  Ent.FContainerTab := self;
  Ent.FTab := Tab.AddRef;
  Ent.FNode := Node;
  Ent.FVal := Val.AddRef as TSqlVal;
  FSyms.AddObject(Name, Ent);
end;

function TSqlSymTab.DoAscending(Name: string; Func: TLookupMethod; var FoundTab: TSqlSymTab): TSqlSymEntry;
var
  ST: TSqlSymTab;
begin
  ST := self;
  result := nil;
  FoundTab := nil;
  while (not Assigned(result)) and Assigned(ST) do
  begin
    result := Func(ST, Name);
    if Assigned(result) then
    begin
      FoundTab := ST;
      Assert(Result.FContainerTab = FoundTab);
    end
    else
      ST := ST.ParentTab;
  end;
end;

function TSqlSymTab.AscendingLookup(Name: string; var FoundTab: TSqlSymTab): TSqlSymEntry;
begin
  result := DoAscending(Name, SLookup, FoundTab);
end;

function TSqlSymTab.AscendingLookup(Name: string): TSqlSymEntry;
var
  Tmp: TSqlSymTab;
begin
  result := DoAscending(Name, SLookup, Tmp);
end;

function TSqlSymTab.AscendingLookupQualified(Name: string; var FoundTab: TSqlSymTab): TSqlSymEntry;
begin
  result := DoAscending(Name, SLookupQualified, FoundTab);
end;

function TSqlSymTab.AscendingLookupQualified(Name: string): TSqlSymEntry;
var
  Tmp: TSqlSymTab;
begin
  result := DoAscending(Name, SLookupQualified, Tmp);
end;

class function TSqlSymTab.SLookup(ST: TSqlSymTab; Name: string): TSqlSymEntry;
begin
  result := ST.Lookup(Name);
end;

class function TSqlSymTab.SLookupQualified(ST: TSqlSymTab; Name: string): TSqlSymEntry;
begin
  result := ST.LookupQualified(Name)
end;

class function TSqlSymTab.NameIsQualified(Name: string): boolean;
begin
  result := Pos('.', Name) > 0;
end;

function TSqlSymTab.Lookup(Name: string): TSqlSymEntry;
var
  idx: integer;
begin
  if Length(Name) = 0 then
    raise ESqlSynException.Create(S_SYMTAB_ZLEN_NAME);

  if FSyms.Find(Name, idx) then
    result := FSyms.Objects[idx] as TSqlSymEntry
  else
    result := nil;
end;

function TSqlSymTab.LookupQualified(Name: string): TSqlSymEntry;
var
  DPos: integer;
  Entry: TSqlSymEntry;
begin
  DPos := Pos('.', Name);
  if DPos > 0 then
  begin
    Entry := Lookup(Copy(Name, 1, Pred(DPos)));
    if Assigned(Entry.Tab) then
      result := (Entry.Tab as TSqlSymTab).LookupQualified(Copy(Name, Succ(DPos), Length(Name)))
    else
      result := nil;
  end
  else
    result := Lookup(Name);
end;

function TSqlSymTab.EntryToQualified(Entry: TSqlSymEntry): string;
var
  PTab: TSqlSymTab;
begin
  result := Entry.Name;
  Assert(Lookup(result) = Entry);
  PTab := self;
  while Assigned(PTab) do
  begin
    //Correlation names can be inserted into temporary symtabs,
    //but those do not change the name resolution for permanent symtabs.
    if not (PTab.FTabType in [stttTopLevel, stttSchema, stttModule]) then
    begin
      //Temp symtabs should still have parents, and we expect the name resolution to
      //be the same in those parent tabs in cases where this fn called.
      //TODO - Warning here?
      PTab := PTab.ParentTab;
    end
    else
    begin
      //Top level tab or named.
      Assert((Length(PTab.SymTabName) > 0) or (not Assigned(PTab.ParentTab)));

      if Assigned(PTab.ParentTab) then
        result := PTab.SymTabName + '.' + result;
      PTab := PTab.ParentTab;
    end;
  end;
end;

function TSqlSymTab.NameToQualified(Name: string): string;
var
  PTab: TSqlSymTab;
begin
  if NameIsQualified(Name) then
    raise ESQLSynInternalException.CreateCtxt(S_SYMTAB_NEED_UNQUALIFIED_NAME + Name, self.FOwnerNode, nil);

  result := Name;
  PTab := self;
  while Assigned(PTab) do
  begin
    //Correlation names can be inserted into temporary symtabs,
    //but those do not change the name resolution for permanent symtabs.
    if not (PTab.FTabType in [stttTopLevel, stttSchema, stttModule]) then
    begin
      //Temp symtabs should still have parents, and we expect the name resolution to
      //be the same in those parent tabs in cases where this fn called.
      //TODO - Warning here?
      PTab := PTab.ParentTab;
    end
    else
    begin
      //Top level tab or named.
      Assert((Length(PTab.SymTabName) > 0) or (not Assigned(PTab.ParentTab)));

      if Assigned(PTab.ParentTab) then
        result := PTab.SymTabName + '.' + result;
      PTab := PTab.ParentTab;
    end;
  end;
end;

function TSqlSymTab.FindByTab(Tab: TReffed; var i: integer): TSqlSYmEntry;
var
  j: integer;
begin
  i := -1;
  result := nil;
  for j := 0 to Pred(FSyms.Count) do
  begin
    if (FSyms.Objects[j] as TSqlSYmEntry).FTab = Tab then
    begin
      result := FSyms.Objects[j] as TSqlSYmEntry;
      i := j;
      exit;
    end;
  end;
end;

function TSqlSymTab.FindByVal(Val: TReffed; var i: integer): TSqlSymEntry;
var
  j: integer;
begin
  i := -1;
  result := nil;
  for j := 0 to Pred(FSyms.Count) do
  begin
    if (FSyms.Objects[j] as TSqlSYmEntry).FVal = Val then
    begin
      result := FSyms.Objects[j] as TSqlSYmEntry;
      i := j;
      exit;
    end;
  end;
end;

function TSqlSymTab.FindByNode(Node: TObject; var i: integer): TSqlSymEntry;
var
  j: integer;
begin
  i := -1;
  result := nil;
  for j := 0 to Pred(FSyms.Count) do
  begin
    if (FSyms.Objects[j] as TSqlSYmEntry).FNode = Node then
    begin
      result := FSyms.Objects[j] as TSqlSYmEntry;
      i := j;
      exit;
    end;
  end;
end;

function TSqlSymTab.FindByRelation(Relation: TSqlRelation; var i: integer): TSqlSymEntry;
var
  j: integer;
begin
  i := -1;
  result := nil;
  for j := 0 to Pred(FSyms.Count) do
  begin
    if Assigned((FSyms.Objects[j] as TSqlSYmEntry).FVal)
      and ((FSyms.Objects[j] as TSqlSYmEntry).FVal.ValType = sgtRelation)
      and ((FSyms.Objects[j] as TSqlSymEntry).FVal.Relation = Relation) then
    begin
      result := FSyms.Objects[j] as TSqlSYmEntry;
      i := j;
      exit;
    end;
  end;
end;

procedure TSqlSymTab.Delete(Name: string);
var
  Ent: TSqlSymEntry;
  idx: integer;
begin
  if FSyms.Find(Name, idx) then
  begin
    Ent := FSyms.Objects[idx] as TSqlSymEntry;
    FSyms.Delete(idx);
    Ent.Release;
  end
  else
    raise ESQLSynException.Create(S_SYMTAB_NOT_FOUND);
end;

function TSqlSymTab.ByIndex(Idx: integer): TSqlSymEntry;
begin
  result := FSyms.Objects[Idx] as TSqlSymEntry;
end;

function TSqlSymTab.Count: integer;
begin
  result := FSyms.Count;
end;

{ TSqlEvalContext }

{ TSqlVal }

function TSqlVal.GetValType: TSqlGeneralType;
begin
  result := FValData.FValType;
end;

procedure TSqlVal.SetValType(ValType: TSqlGeneralType);
begin
  if ValType <> FValData.FValType then
  begin
    case FValData.FValType of
      sgtNatString, sgtString, sgtBitString, sgtHexString: FValData.StrData := '';
      sgtRelation: FValData.Relation.Release;
    end;
    FValData.FValType := ValType;
    case FValData.FValType of
      sgtExactNumeric: FValData.ExactVal := 0;
      sgtApproxNumeric: FValData.ApproxVal := 0;
      sgtNatString, sgtString, sgtBitString, sgtHexString: FValData.StrData := '';
      sgtDate, sgtTime, sgtTimestamp: FillChar(FValData.TimeVal, sizeof(FValData.TimeVal), 0);
      sgtRelation: FValData.Relation := nil;
      sgtTruthValue: FValData.TruthVal := tvtUnknown;
    end;
  end;
end;

class function TSqlVal.MakeFromRelation(R: TSqlRelation): TSqlVal;
begin
  result := TSqlVal.Create;
  result.ValType := sgtRelation;
  result.FValData.Relation := R;
end;

class function TSqlVal.VToR(V: TSqlVal): TSqlRelation;
begin
  if not (Assigned(V) and (V.FValData.FValType = sgtRelation)) then
    raise ESqlSynInternalException.Create(S_VALUE_NOT_A_RELATION);
  result := V.FValData.Relation;
end;

function TSqlVal.GetExactVal: int64;
begin
  if not (FValData.FValType in [sgtExactNumeric]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  result := FValData.ExactVal;
end;

procedure TSqlVal.SetExactVal(Val: int64);
begin
  if not (FValData.FValType in [sgtExactNumeric]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  FValData.ExactVal := Val;
end;

function TSqlVal.GetApproxVal: double;
begin
  if not (FValData.FValType in [sgtApproxNumeric]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  result := FValData.ApproxVal;
end;

procedure TSqlVal.SetApproxVal(Val: double);
begin
  if not (FValData.FValType in [sgtApproxNumeric]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  FValData.ApproxVal := Val;
end;

function TSqlVal.GetStrVal: string;
begin
  if not (FValData.FValType in [sgtNatString, sgtString, sgtBitString, sgtHexString]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  result := FValData.StrData;
end;

procedure TSqlVal.SetStrVal(Val: string);
begin
  if not (FValData.FValType in [sgtNatString, sgtString, sgtBitString, sgtHexString]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  //TODO - Validate string data? Similar to parser routines, or done
  //elsewhere in type system?
  FValData.StrData := Val;
end;

function TSqlVal.GetDateTimeVal: TDateTime;
begin
  if not (FValData.FValType in [sgtDate, sgtTime, sgtTimestamp]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  result := FValData.TimeVal;
end;

procedure TSqlVal.SetDateTimeVal(Val: TDateTime);
begin
  if not (FValData.FValType in [sgtDate, sgtTime, sgtTimestamp]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  FValData.TimeVal := Val;
end;

function TSqlVal.GetRelation: TSqlRelation;
begin
  if not (FValData.FValType in [sgtRelation]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  result := FValData.Relation;
end;

procedure TSqlVal.SetRelation(Val: TSqlRelation);
begin
  if not (FValData.FValType in [sgtRelation]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  FValData.Relation := Val;
end;

function TSqlVal.GetTruthVal: TSqlSynTruth;
begin
  if not (FValData.FValType in [sgtTruthValue]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  result := FValData.TruthVal;
end;

procedure TSqlVal.SetTruthVal(Val: TSqlSynTruth);
begin
  if not (FValData.FValType in [sgtTruthValue]) then
    raise ESqlSynInternalException.Create(S_WRONG_ACCESSOR_FOR_TYPE + IntToStr(Ord(FValData.FValType)));
  FValData.TruthVal := Val;
end;

destructor TSqlVal.Destroy;
begin
  if FValData.FValType = sgtRelation then
    FValData.Relation.Release;
  inherited;
end;

{ TSqlRelation }

constructor TSqlRelation.Create;
begin
  inherited;
  FCalculatedRows := TList.Create;
  FContainedRows := TList.Create;
  FBaseTableRows := TList.Create;
end;

destructor TSqlRelation.Destroy;
var
  i: integer;
  PCalc: PSQLCalcRowStruct;
  PContained: PSQLContainedRowStruct;
  PBase: PSqlBaseRowStruct;
begin
  SetLength(FColDefs, 0);
  ClearValList(FContainedRelations);
  for i := 0 to Pred(FCalculatedRows.Count) do
  begin
    PCalc := FCalculatedRows[i];
    ClearValList(PCalc.Vals);
    Dispose(PCalc);
  end;
  FCalculatedRows.Free;
  for i := 0 to Pred(FContainedRows.Count) do
  begin
    PContained := FContainedRows[i];
    SetLength(PContained.RowIndexes, 0);
    Dispose(PContained);
  end;
  FContainedRows.Free;
  for i := 0 to Pred(FBaseTableRows.Count) do
  begin
    PBase := FBaseTableRows[i];
    PBase.Release;
  end;
  FBaseTableRows.Free;
  inherited;
end;

function TSqlRelation.GetRowCount: integer;
begin
  result := 0;
  Assert((result = 0) or (FCalculatedRows.Count = 0) or (FCalculatedRows.Count = result));
  if FCalculatedRows.Count > result then
    result := FCalculatedRows.Count;
  Assert((result = 0) or (FContainedRows.Count = 0) or (FContainedRows.Count = result));
  if FContainedRows.Count > result then
    result := FContainedRows.Count;
  Assert((result = 0) or (FBaseTableRows.Count = 0) or (FBaseTableRows.Count = result));
  if FBaseTableRows.Count > result then
    result := FBaseTableRows.Count;
end;

function TSqlRelation.GetColCount: integer;
begin
  result := Length(FColDefs);
end;

function TSqlRelation.GetColumn(i: integer): TSqlRelationColDef;
begin
  if (i >= 0) and (i < Length(FColDefs)) then
    result := FColDefs[i]
  else
    raise ESQLSynInternalException.Create(S_COL_DEF_OOR);
end;

function TSqlRelation.CanCoerceToVal: boolean;
begin
  Assert(false);
  //TODO - write this.
end;

function TSqlRelation.CoercedVal: TSqlVal;
begin
  Assert(false);
  //TODO - write this.
end;

class function TSqlRelation.FromVal(Val: TSqlVal): TSqlRelation;
begin
  Assert(false);
  //TODO - write this.
end;


class function TSqlRelation.TableIdentToRelation(T: TObject; TableName: string): TSqlRelation;

  procedure SetupTableMeta(TblMeta: TMemAPITableMetadata);
  var
    FNames: TStringList;
    i: integer;
    FT: TMDBFieldType;
  begin
    FNames := TblMeta.GetFieldNames;
    try
      SetLength(result.FColDefs, FNames.Count);
      for i := 0 to Pred(FNames.Count) do
      begin
        if Pos('.', FNames[i]) > 0 then
          raise ESqlSynException.CreateCtxt(S_FIELD_NAME_BUILDING_RELATION + FNames[i], nil, nil);
        //TODO - Other field name checks when building field name.
        if not TblMeta.FieldInfo(FNames[i], FT) then
          raise ESQLSynException.CreateCtxt(S_NO_FIELD_INFO_BUILDING_RELATION + FNames[i], nil, nil);
        result.FColDefs[i].BaseFieldName := FNames[i];
        result.FColDefs[i].Name := UpperCase(FNames[i]);
        result.FColDefs[i].Resolve := srrBaseTableField;
        result.FColDefs[i].BaseFieldOffset := i;
        //TODO - No inherent type info in the col definition?
      end;
    finally
      FNames.Free;
    end;
  end;

  procedure SetupTableData(TblData: TMemAPITablePtrAccess);
  var
    RowFields: PSqlBaseRowStruct;
  begin
    RowFields := TblData.FirstRowFields;
    while Assigned(RowFields) do
    begin
      result.FBaseTableRows.Add(RowFields.AddRef);
      RowFields := TblData.NextRowFields;
    end;
  end;

var
  DBAPI: TMemAPIDatabase;
  TblMeta: TMemAPITableMetadata;
  TblData: TMemAPITablePtrAccess;
  Tr: TMemDBTransaction;

begin
  Tr := T as TMemDBTransaction;
  result := TSqlRelation.Create;
  try
    DBAPI := Tr.GetAPI;
    try
      TblMeta := DBAPI.GetAPIObjectFromEntity(TableName, APITableMetadata, true) as TMemAPITableMetadata;
      try
        SetupTableMeta(TblMeta);
      finally
        TblMeta.Free;
      end;
      TblData := DBAPI.GetAPiObjectFromEntity(tableName, APITablePtrAccess, true) as TMemAPITablePtrAccess;
      try
        SetupTableData(TblData);
      finally
        TblData.Free;
      end;
    finally
      DBAPI.Free;
    end;
  except
    Result.Release;
    raise;
  end;
end;

class function TSqlRelation.RenamedColumns(V: TSqlVal; Cols: TStringList): TSqlVal;
var
  i: integer;
  Rel, ResRel: TSqlRelation;
  RowMap: PSQLContainedRowStruct;
begin
  if (not Assigned(V)) or (not Assigned(Cols)) then
    raise ESQLSynInternalException.Create(S_RENAME_COLS_NULL_INPUT);
  Rel := V.VToR(V);
  if Cols.Count <> Length(Rel.FColDefs) then
    raise ESQLSynInternalException.Create(S_RENAME_COLS_INCONSISTENT_COUNT);
  for i := 0 to Pred(Cols.Count) do
  begin
    if (Length(Cols[i]) = 0) or (Pos('.', Cols[i]) > 0) then
      raise ESqlSynException.Create(S_RENAME_BAD_COL_NAME);
  end;
  ResRel := TSqlRelation.Create;
  try
    SetLength(ResRel.FColDefs, Cols.Count);
    SetLength(ResRel.FContainedRelations, 1);
    ResRel.FContainedRelations[0] := V.AddRef as TSqlVal;
    for i := 0 to Pred(Cols.Count) do
    begin
      ResRel.FColDefs[i].Name := Cols[i];
      ResRel.FColDefs[i].BaseFieldName := '';
      ResRel.FColDefs[i].Resolve := TSqlRelationResolve.srrContainedCol;
      ResRel.FColDefs[i].ContainedRelationOffset := 0;
      ResRel.FColDefs[i].ContainedColOffset := i;
    end;
    //1:1 linear row mapping.
    for i := 0 to Pred(Rel.RowCount) do
    begin
      New(RowMap);
      SetLength(RowMap.RowIndexes, 1);
      RowMap.RowIndexes[0] := i;
      ResRel.FContainedRows.Add(RowMap);
    end;
    result := TSqlVal.MakeFromRelation(ResRel);
  except
    ResRel.Release;
    raise;
  end;
end;

function TSqlRelation.ColumnByName(Name: string; var i: integer): boolean;
var
  idx: integer;
begin
  for idx := Low(FColDefs) to High(FColDefs) do
    if FColDefs[i].Name = Name then
    begin
      i := idx;
      result := true;
      exit;
    end;
  result := false;
  idx := -1;
end;


{ TMemAPITablePtrAccess }

function TMemAPITablePtrAccess.FirstRowFields: TMemStreamableList;
begin
  if Assigned(FCursor) then
    FreeAndNil(FCursor);
  FCursor := Table.API_DataLocate(FAssociatedTransaction, FTidLocalHint, FCursor, ptFirst, '');
  if Assigned(FCursor) then
    result := Table.API_DataRawFieldList(FAssociatedTransaction, FTidLocalHint, FCursor)
  else
    result := nil;
end;

function TMemAPITablePtrAccess.NextRowFields: TMemStreamableList;
var
  NCursor: TMemDBCursor;
begin
  NCursor := Table.API_DataLocate(FAssociatedTransaction, FTidLocalHint, FCursor, ptNext, '');
  FCursor.Free;
  FCursor := NCursor;
  if Assigned(FCursor) then
    result := Table.API_DataRawFieldList(FAssociatedTransaction, FTidLocalHint, FCursor)
  else
    result := nil;
end;

destructor TMemAPITablePtrAccess.Destroy;
begin
  FCursor.Free;
  inherited;
end;

end.
