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
  Classes;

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
    sevResolveCatalogObjects
  );
  //NIL eval context implies default execution mode.

  TSqlEvalPopulateMode = (
    epmSchemaBasedName
  );

  TSqlEvalContextRec = record
    //TODO - Silly things like strings
  case FEvalMode: TSqlEvalMode of
    sevDefault: ();
    sevResolveCatalogObjects: ();
//    sevPopulateSymTab: (
//      EPMMode: TSqlEvalPopulateMode;
//    );
    //TODO - Other cases.
  end;

{$IFDEF USE_TRACKABLES}
  TSqlEvalContext = class(TTrackable)
{$ELSE}
  TSqlEvalContext = class
{$ENDIF}
  private
    FEvalMode: TSqlEvalMode;
  public
    property EvalMode: TSqlEvalMode read FEvalMode write FEvalMode;
  end;

  //Expect some level of coercion allowed between literal types, and
  //general types, but we'll get there in a bit.
  //This is what you'd expect a basic language type to be.

  TSQLGeneralType = (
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
  public
    class function MakeFromRelation(R: TSqlRelation): TSqlVal;
    class function VToR(V: TSqlVal): TSqlRelation;
    destructor Destroy; override;
    property ValType: TSqlGeneralType read GetValType write SetValType;
  end;

  TSqlValList = array of TSqlVal;

  TSqlRelationResolve = (
    srrCalculated,
    srrBaseTableField,
    srrContainedCol
  );

  TSqlRelationColDef = record
    Name: string;
    case Resolve: TSqlRelationResolve of
    srrBaseTableField : ();
    srrContainedCol: ();
    srrCalculated: ();
  end;
  TSqlRelationColDefs = array of TSQLRelationColDef;



{$IFDEF USE_TRACKABLES}
  TSqlRelation = class(TTrackedReffed)
{$ELSE}
  TSqlRelation = class(TReffed)
{$ENDIF}
  private
    FColDefs: TSqlRelationColDefs;
    FContainedRelations: TSqlValList;
    FCalculatedRows: TList;
    FContainedRows: TList;
    FBaseTableRows: TList;
  protected
   function GetRowCount: integer;
   function GetColCount: integer;
  public
    function CanCoerceToVal: boolean;
    function CoercedVal: TSqlVal;
    class function FromVal(Val: TSqlVal): TSqlRelation;

    class function TableIdentToRelation(TableName: string): TSqlRelation;
    class function RenamedColumns(V: TSqlRelation; Cols: TStringList): TSqlRelation;
    property RowCount: integer read GetRowCount;
    property ColCount: integer read GetColCount;
  end;


  //TODO - SymTabs etc need to deal with persistent schema etc,
  //but for the moment, we'll just do it fly-by-night.
  //e.g. Catalog objects with possibly no underlying syntax?

  //TODO - Some of these are catalog objects, and some arent ...
  TSqlSymTabType = (stttTopLevel,
                    stttSchema,
                    stttModule);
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
                    sttColRefCorrelation //TODO.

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
    FContainerTab, FTab, FVal: TReffed;
    FNode: TObject;
  public
    destructor Destroy; override;

    property Name: string read FName;
    property EntryType: TSqlSymEntryType read FEntryType;
    property ContainerTab: TReffed read FContainerTab;
    property Tab: TReffed read FTab;
    property Val: TReffed read FVal;
    property Node: TObject read FNode;
  end;

  //TODO - Using one namespace for all object types.
  //strictly speaking they should be distinct per type of object.

  //TODO - Bit more thinking on when we can have SymTab with node or
  //node without SymTab.

  TSqlSymTab = class;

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
    function DoAscending(Name: string; Func: TLookupMethod): TSqlSymEntry;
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

    function AscendingLookup(Name: string): TSqlSymEntry;
    function AscendingLookupQualified(Name: string): TSqlSymEntry;

    class function NameIsQualified(Name: string): boolean;

    function Lookup(Name: string): TSqlSymEntry;
    function LookupQualified(Name: string): TSqlSymEntry;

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
  procedure ClearList(var L: TSqlValList);

  function NullOrDefaultEval(C: TSqlEvalContext): boolean;

implementation

uses
  Sql92Nodes;

const
  S_SYMTAB_NOT_FOUND = 'Symbol table delete: not found';
  S_SYMTAB_ZLEN_NAME = 'Symbol for insert, delete or lookup is empty';
  S_SYMTAB_MAKE_QUAL_VIA_ANON_SYMTAB = 'Attempt to make a qualified name via an anonymous symtab';
  S_SYMTAB_NEED_UNQUALIFIED_NAME = 'Need unqualified name for qualified resolution: ';
  S_VALUE_NOT_A_RELATION = 'SQLValue not a relation';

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

procedure ClearList(var L: TSqlValList);
var
  i: integer;
begin
  for i := Low(L) to High(L) do
    L[i].Release;
  SetLength(L, 0);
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
  if Assigned(FOwnerNode) then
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
  Ent := Lookup(Name);
  if Assigned(Ent) then
  begin
    raise ESQLSynException.Create(S_SYMTAB_DUP_NAME + Name + ' ' +
                            EntryTypeStr[EntryType] +
                            S_SYMTAB_CONFLICTS_WITH +
                            EntryTypeStr[Ent.EntryType]);
  end;

  Ent := TSqlSymEntry.Create;
  Ent.FName := Name;
  Ent.FEntryType := EntryType;
  Ent.FContainerTab := self;
  Ent.FTab := Tab.AddRef;
  Ent.FNode := Node;
  Ent.FVal := Val.AddRef;
  FSyms.AddObject(Name, Ent);
end;

function TSqlSymTab.DoAscending(Name: string; Func: TLookupMethod): TSqlSymEntry;
var
  ST: TSqlSymTab;
begin
  ST := self;
  result := nil;
  while (not Assigned(result)) and Assigned(ST) do
  begin
    result := Func(ST, Name);
  end;
end;

function TSqlSymTab.AscendingLookup(Name: string): TSqlSymEntry;
begin
  result := DoAscending(Name, SLookup);
end;

function TSqlSymTab.AscendingLookupQualified(Name: string): TSqlSymEntry;
begin
  result := DoAscending(Name, SLookupQualified);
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
    if not (Assigned(PTab.ParentTab) = (Length(PTab.SymTabName) > 0)) then
      raise ESqlSynInternalException.CreateCtxt(S_SYMTAB_MAKE_QUAL_VIA_ANON_SYMTAB, self.FOwnerNode, nil);
    if Length(PTab.SymTabName) > 0 then
    begin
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
    if not (Assigned(PTab.ParentTab) = (Length(PTab.SymTabName) > 0)) then
      raise ESqlSynInternalException.CreateCtxt(S_SYMTAB_MAKE_QUAL_VIA_ANON_SYMTAB, self.FOwnerNode, nil);
    if Length(PTab.SymTabName) > 0 then
    begin
      result := PTab.SymTabName + '.' + result;
      PTab := PTab.ParentTab;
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
  if not Assigned(V) and (V.FValData.FValType = sgtRelation) then
    raise ESqlSynInternalException.Create(S_VALUE_NOT_A_RELATION);
  result := V.FValData.Relation;
end;

destructor TSqlVal.Destroy;
begin
  if FValData.FValType = sgtRelation then
    FValData.Relation.Release;
  inherited;
end;

{ TSqlRelation }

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

class function TSqlRelation.TableIdentToRelation(TableName: string): TSqlRelation;
begin
  Assert(false);
  //TODO - write this.
end;

class function TSqlRelation.RenamedColumns(V: TSqlRelation; Cols: TStringList): TSqlRelation;
begin
  Assert(false);
  //TODO - write this.
end;

function TSqlRelation.GetRowCount: integer;
begin
  Assert(false);
  //TODO - write this.
end;

function TSqlRelation.GetColCount: integer;
begin
  Assert(false);
  //TODO - write this.
end;

end.
