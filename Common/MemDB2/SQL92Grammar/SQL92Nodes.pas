unit SQL92Nodes;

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

uses CommonNodes, SysUtils, Trackables, SQL92Data, MemDB2Misc, MemDB2,
  MemDB2SQLAPI, Classes;

{ N.B All this written with "bare minimum necessary" at the moment.
  I don't yet know how the various subsystems / structures will pan out,
  so, I'm just trying to keep things with a minimum of compexity to start
  with. i.e. we have enumerated types for "what sort of", when we
  expect class overrides / specialisation may handle that later on.

  The way I am doing things here is pretty "dumb-ass" and
  simple, It's more important at the moment to have something that works,
  albeit slowly, rather than have the worlds most complicated query
  optimiser which then proves to be a nightmare to debug.}

//Yes, we want RTTI for this unit.
{$IFOPT M+}
  {$DEFINE SQLSYN_M_WAS_ON}
{$ENDIF}
{$M+}

const
  NodeTypeSQL = 5;

{
  TODO - Undefined in type enumerations.
  ValidateAST checks these initially.

  TODO - Set type fields in parent classes in constructors?

  TODO - Query the AI about uses of lists:
   - Where flattened, where not.
   - Where specific list class, where not.

   Need general points:
   - Arbitrary list lengths not flattened.
   - Discrete number of args or clauses flattened.
   - Review where specific list classes are used,
     whether necessary, perhaps we could use enumerators in the containing
     classes.

   TODO - For things which are not List, Ident, Expr
     - Put them under TSqlSynStructural, and have fields init.

For the semantic phase. The parser currently accepts all of these, and they
should be rejected:

(7) NULL and DEFAULT anywhere in an expression.
(8) * in any set function, e.g. SUM(*). COUNT() also parses, because
    set_quantifier_args still begins with |, which gives it an empty first
    alternative. Deleting that | is a one-line fix if you want it now.
(9) COALESCE with only one argument.
(10) Four-part table names.
(11) A row value such as (a, b) on the left of LIKE.
(12) Row subqueries. These parse as scalar subqueries, so a subquery in a
     row position needs to be treated as a row subquery.

  New: attributes written after an ignored CHECK constraint attach to the
  constraint before it. That goes away once CHECK builds a node, as part
  of your nil TODO.
}

  //TODO - We have expr types,
  // structural types etc - also need a node base type.

  //Which direct descendant of TSQLSynNode a node is: set by the constructor,
  //from the class. Each of those classes has its own type field telling its
  //descendants apart (ExprType, StructuralType, then LitType, PredicateType
  //etc. further down), so a node's class can be found by following the
  //type fields down from here.

type
  TSQLSynNodeType = (
    sntNode,              //TSQLSynNode itself. Should not occur.
    sntList,              //TSqlSynList
    sntExpr,              //TSQLSynExpr
    sntIdent,             //TSQLSynIdent
    sntType,              //TSQLSynType
    sntStructural         //TSQLSynStructural
  );

  TSqlSynTopLevel = class;
  TSqlSynList = class;

  TSQLSynNode = class(TCommonNode)
  private
    FSNodeType: TSQLSynNodeType;
  protected
    function GetObjectIdx(ClassPropVal: TSqlSynNode): integer;
    function GetObjectFromIdx(ClassIdx: Integer): TSqlSynNode;

    procedure CopyProperties(Src:TSqlSynNode; CopyPlainProps: boolean; CopyClassProps: boolean);
    procedure CopyPlainProperties(Src:TSqlSynNode);
    procedure CloneChildren(Src: TSqlSynNode);
    procedure CopyClassProperties(Src: TSqlSynNode);

    function GetSymTab: TSqlSymTab; virtual;
    procedure SetSymTab(Tab: TSqlSymTab); virtual;
    function ApplySchemaNaming(Name: string): string;
  public
    //Absolute top level node.
    function Top: TSqlSynTopLevel;
    //Go up tree of expressions until one is the top level expr.
    function ExprTop: TSqlSYnNode;
    //If I am an item in a list, find the parent of that list object.
    procedure LParent(out List: TSqlSynList; out LParent: TSqlSynNode);

    function Eval(Ctxt: TSqlEvalContext): TSqlVal; virtual;

    function AsText: string; override;
    constructor Create; virtual;
    constructor CreateWithTracker(Tracker: TTracker); virtual;
    destructor Destroy; override;

    function FirstChild: TSQLSynNode; inline;
    function LastChild: TSQLSynNode; inline;
    function NextSibling: TSQLSynNode; inline;
    function PrevSibling: TSQLSynNode; inline;

    procedure InsertHeadChild(Dest: TSQLSynNode);
    procedure InsertTailChild(Dest: TSQLSynNode);

    procedure InsertAfterSibling(Dest: TSQLSynNode);
    procedure InsertBeforeSibling(Dest: TSQLSynNode);

    procedure RemoveFromTree;

    procedure ValidateAST;
    procedure ValidateSelf; virtual;

    // String representation of entire SQL tree below this node.
    function TreeAsText: string; virtual;

    //Make the cloning logic for these classes as automated as possible.
    //Not virtual, so that calling them on NIL safely returns NIL.
    //They are polymorphic anyway (via ClassType): override Assign /
    //DeepAssign instead.
    function Clone: TSQLSynNode;
    function DeepClone: TSqlSynNode;
    //Generally do not need to override these,
    //TypInfo does the work for ordinal and class properties.
    //Only override if other non-simple internal state needs
    //copying at clone time.
    procedure Assign(Src: TSqlSynNode); virtual;
    procedure DeepAssign(Src: TSqlSynNode); virtual;

    //Similar to OptionalError in parser.
    procedure OptionalExecError(ErrType: TMemDBSQLErrorOption);
    procedure LogExecOutput(Msg: string);

    //TODO - Enclosing sym tab order should be same as sym tab containment,
    //however details of temp/query-bound sym tabs and AS not yet finalised.
    function GetEnclosingSymTab: TSqlSymTab;
    property SymTab: TSqlSymTab read GetSymTab write SetSymTab;
  published
    //Set where each node is created (the .y actions).
    property SNodeType: TSQLSynNodeType read FSNodeType write FSNodeType;
  end;

  TSQLSynNodeClass = class of TSQLSynNode;

  //An ordered list of child nodes.
  //Rely on tracking and assertions to make sure this is not misused.
  TSqlSynList = class(TSqlSynNode)
  public
    procedure MergeEvalResult(Ctxt: TSqlEvalContext; var Res: TSqlVal; CRes: TSqlVal); virtual;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
    function TreeAsText: string; override;
  end;

  //These not strictly done by type, i.e.
  //and, or, etc ops might be applicable to more than one datatype,
  //and these are based around parser classifications, not
  //semantic classifications.
  TSqlSynExprType = (
    setLiteral,
    setIdentWrapper,
    setUnaryNot,
    setUnaryPostfixIntervalQualifier,
    //todo Unary postfix timezones, and Unary postfix collations.
    setUnaryPlus,
    setUnaryMinus,
    setBinaryOr,
    setBinaryAnd,
    setBinaryTest,
    setBinaryMul,
    setBinaryDiv,
    setBinaryAdd,
    setBinarySub,
    setBinaryCat,
    setPredicate,
    setRValConstructor,
    setTValConstructor,
    setSetFunction,
    setParameter,
    setQueryUnion,
    setQueryExcept,
    setQueryIntersect,
    setQuerySelect,
    setDirectQueryWrapper,
    setCorrelation,
    setJoin,
    setExplicitTable,
    setCaseAbbr,
    setSimpleSearchedCase,
    setCast,
    setNumericFunction,
    setCharacterFunction,
    setSpecification
  );

  TSQLSynExpr = class(TSqlSynNode)
  private
    FParenCount: integer;
    FExprType: TSqlSynExprType;
  public
    function ExprText: string; virtual;
    function TreeAsText: string; override;
  published
    //Number of brackets round this expression in the source.
    property ParenCount: integer read FParenCount write FParenCount;
    property ExprType: TSqlSynExprType read FExprType write FExprType;
  end;

  TSqlSynIdent = class;

  TSqlSynIdentWrapper = class(TSqlSynExpr)
  private
    FIdent: TSqlSynIdent;
  public
    function ExprText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    property Ident: TSqlSynIdent read FIdent write FIdent;
  end;

  TSQLSynLiteralType = (
    //Basic, simple string represented literals.
    sltUnsInt,
    sltInt,
    sltExactNumeric,
    sltApproxNumeric,
    sltSignedExactNumeric,
    sltSignedApproxNumeric,
    sltNatString,
    sltString,
    sltBitString,
    sltHexString,
    sltIntervalString,
    sltDate,
    sltTime,
    sltTimestamp,
    //Compound literals
    sltInterval,
    sltBuiltIn, //Need to separate "as evaluated" type from "parser type".
    sltTruthValue
  );

  TSQLSynLiteral = class(TSQlSynExpr)
  private
    FText: string;
    FLitType: TSQLSynLiteralType;
  public
    function ExprText: string; override;
  published
    property Text: string read FText write FText;
    property LitType: TSQLSynLiteralType read FLitType write FLitType;
  end;

  TSQLSynIntervalStringType = (
    istPlainInt,
    istYearMonth,
    istDayTime1,
    istDayTime2,
    istDayTime3,
    istTime1,
    istTime2,
    istTime3);

  TSQLSynIntervalStringLiteral = class(TSQLSynLiteral)
  private
    FIntervalStringType: TSQLSynIntervalStringType;
  public
  published
    property IntervalStringType: TSQLSynIntervalStringType
      read FIntervalStringType write FIntervalStringType;
  end;

  TSQLSynIntervalQualifier = class;

  TSQLSynIntervalLiteral = class(TSQLSynLiteral)
  private
    FInterval: TSQLSynIntervalStringLiteral;
    FQualifier: TSQLSynIntervalQualifier;
    FNegated: boolean;
  public
    function ExprText: string; override;
  published
    property Negated: boolean read FNegated write FNegated;
    property Interval: TSQLSynIntervalStringLiteral read FInterval write FInterval;
    property Qualifier: TSQLSynIntervalQualifier read FQualifier write FQualifier;
  end;

  TSQLSynIdent = class(TSqlSynNode)
  private
    FSqlText: string;
    FIdentName: string;
    FWildcard: boolean;
    FLocalName: boolean;
  public
    function TreeAsText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    //The name as written: delimited parts keep their quotes.
    property SqlText: string read FSqlText write FSqlText;
    property IdentName: string read FIdentName write FIdentName;
    property Wildcard: boolean read FWildcard write FWildCard;
    property LocalName: boolean read FLocalName write FLocalName;
  end;

  TSQLSynType = class(TSqlSynNode)
  private
    FGeneralType: TSQLGeneralType;
  public
    function TreeAsText: string; override;
  published
    property GeneralType: TSQLGeneralType read FGeneralType write FGeneralType;
  end;

  TSQLSynIntervalType = class(TSQLSynType)
  private
    FQualifier: TSQLSynIntervalQualifier;
  public
    function TreeAsText: string; override;
  published
    property Qualifier: TSQLSynIntervalQualifier read FQualifier write FQualifier;
  end;

  TSQLSynQualField = (
    sqfSecond,
    sqfMinute,
    sqfHour,
    sqfDay,
    sqfMonth,
    sqfYear
  );

  { Built in functions / constants which are effectively exprs. }
  TSQLSynBuiltInType = (
    sftCurrentDate,
    sftCurrentTime,
    sftCurrentTimestamp,
    sftUser,
    sftCurrentUser,
    sftSessionUser,
    sftSystemUser,
    sftNull,
    sftValue
  );

  TSqlSynBuiltin = class(TSqlSynLiteral)
  private
    FBuiltInType: TSqlSynBuiltinType;
  public
    function ExprText: string; override;
  published
    property BuiltInType: TSQLSynBuiltinType read FBuiltInType write FBuiltInType;
  end;

  //TODO - I'm going to worry about identifier resolution
  //and namespaces a bit later, because there are many and varied ways of introducing them.
  TSQLSynStructuralType = (
    sstModule,
    sstModuleAuth,
    sstTopLevel,
    sstCreateOrDecl,
    sstAlter,
    sstDrop,
      //Whereyou're actually creating or declaring underlying objects in the DB,
      //not just SQL syntactical / semantic constructs.
    sstColDef,
    sstConstraint,
    sstConstraintDetail,
    sstRefAction,
    sstConstraintAttributes,
    sstDerivedColumn,
    sstJoinSpec,
    sstSortSpecification,
    sstUpdatability,
    sstProcedure,
    sstParameterDecl,
    sstStatusParamDecl,
    sstMiscStatement,
    sstPrivilege,
    //TODO - Prob make drop its own sst not a misc statement.
    sstAlterTableAction,
    sstAlterDomainAction,
    sstDmlWithCursor,
    sstDmlNoCursor,
    sstFetchOrientation,
    sstSetClause,
    sstTransactionMode,
    sstSimpleCaseWhen,
    sstTrimSpecification,
    sstIntervalQualifier,
    sstSelectList
  );

  TSQLSynStructural = class(TSQLSynNode)
  private
    FStructuralType: TSQLSynStructuralType;
  public
  published
    property StructuralType:TSQLSynStructuralType read FStructuralType write FStructuralType;
  end;

  TSQLSynIntervalQualifier = class(TSQLSynStructural)
  private
    FStart, FEnd: TSQLSynQualField;
  public
    function TreeAsText: string; override;
  published
    property Start: TSQLSynQualField read FStart write FStart;
    property _End: TSQLSynQualField read FEnd write FEnd;
  end;

  TSQLSynNamedStructural = class(TSQLSynStructural)
  private
    FName: TSqlSynIdent;
    //TODO - First and last pointers for contained list of stuff?
  public
  published
    property Name:TSqlSynIdent read FName write FName;
  end;


  TSqlSynCreateOrDeclTable = class;

  TSqlSynTopLevel = class(TSQLSynStructural)
  protected
    //Transaction and autocommit behaviour.
    //Module and external function calls may faff with these later.
    FTransaction, FAutoTransaction: TMemDBTransaction;
    FAutoRWRead: boolean;
    FAutoExclusive: boolean;
    FIso: TMDBIsolationLevel;
    FTMAPI: TMemAPISQL;
    FLogStream: TStream;
    FSymTab: TSqlSymTab;

    procedure PostTxionStart(Txion: TMemDBTransaction);
    procedure ManualCommitTxion;
    procedure ManualRollbackTxion;
    procedure ManualStartTxion(Read: boolean; Exclusive: boolean; Iso: TMDBIsolationLevel);
    function StartTxionInternal(Read: boolean; Exclusive: boolean; Iso: TMDBIsolationLevel): TMemDBTransaction;
    procedure AutoStartTxion;
    procedure AutoCommitTxion;
    procedure AutoTxionStatement(Node: TSqlSynNode;
      out NeedsTxion: boolean;
      out CanAutoCommit: boolean);

    function GetSymTab: TSqlSymTab; override;
    procedure SetSymTab(Tab: TSqlSymTab); override;
  public
    function GetActiveTransaction: TMemDBTransaction;

    constructor Create; override;
    constructor CreateWithTracker(Tracker: TTracker); override;
    destructor Destroy; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
    function TreeAsText: string; override;
    property LogStream: TStream read FLogStream write FLogStream;
    property TMAPI: TMemAPISQL read FTMAPI write FTMAPI;
  end;

  TSqlSynModuleAuth = class;

  TSQLSynModule = class(TSQLSynNamedStructural)
  private
    FLanguage: TSQLSynIdent;
    FAuthClause: TSqlSynModuleAuth;
    FTempTables: TSqlSynList;
    FContents: TSqlSynList;
    FSymTab: TSqlSymTab;
  protected
    function GetSymTab: TSqlSymTab; override;
    procedure SetSymTab(Tab: TSqlSymTab); override;
  public
    destructor Destroy; override;

    function TreeAsText: string; override;
  published
    property Language: TSqlSynIdent read FLanguage write FLanguage;
    property AuthClause: TSqlSynModuleAuth read FAuthClause write FAuthClause;
    property TempTables: TSqlSynList read FTempTables write FTempTables;
    property Contents: TSqlSynList read FContents write FContents;
  end;

  TSqlSynModuleAuth = class(TSqlSynNamedStructural)
  private
    FSchema: TSQLSynIdent;
    FAuth: TSQLSynIdent;
  public
    function TreeAsText: string; override;
  published
    property Schema: TSQLSynIdent read FSchema write FSchema;
    property Auth: TSQLSynIdent read FAuth write FAuth;
  end;

  TSQLSynCreateOrDeclType = (
    codTable,
    codCursor,
    codSchema,
    codDomain,
    codView,
    codAssertion
  ) ;

  TSQLSynCreateOrDecl = class(TSQLSynNamedStructural)
  private
    FType: TSQlSynCreateOrDeclType;
  public
  published
    property CreateOrDeclType: TSQlSynCreateOrDeclType read FType write FType;
  end;

  TSqlSynCreateOrDeclTableOpts = (
    dtoNone,
    dtoGlobalTemporary,
    dtoLocalTemporary
  );

  TSqlSynRowCommitAction = (
    rcaUnspecified,
    rcaCommitRows,
    rcaDeleteRows
  );

  TSqlSynColDef = class;
  TSqlSynConstraint = class;

  TSqlSynCreateOrDeclTable = class(TSQLSynCreateOrDecl)
  private
    FDeclared: boolean;
    FTempOpts: TSqlSynCreateOrDeclTableOpts;
    FElementList: TSqlSynList;
    FRowCommitAction: TSqlSynRowCommitAction;
  public
    function TreeAsText: string; override;
  published
    //DECLARE LOCAL TEMPORARY TABLE (in a module) rather than CREATE.
    property Declared: boolean read FDeclared write FDeclared;
    property TempOpts: TSqlSynCreateOrDeclTableOpts read FTempOpts write FTempOpts;
    property ElementList: TSqlSynList read FElementList write FElementList;
    property RowCommitAction: TSqlSynRowCommitAction
      read FRowCommitAction write FRowCommitAction;
  end;

  TSqlSynColDef = class(TSQLSynNamedStructural)
  private
    FDataType: TSqlSynNode; //Might be datatype or domain ...
    FDefault: TSqlSynLiteral;
    FConstraints: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property Datatype: TSqlSynNode read FDataType write FDataType;
    property _Default: TSqlSynLiteral read FDefault write FDefault;
    property Constraints: TSqlSynList read FConstraints write FConstraints;
  end;

  { The idea here is we'll post process column constraints into table
    constraints after parse ...}
  TSqlSynConstraintType = (
    sctColumn,
    sctTable,
    sctDomain);

  TSqlSynConstraintDetail = class;
  TSqlSynConstraintAttributes = class;

  TSqlSynConstraint = class(TSQLSynNamedStructural)
  private
    FConstraintType: TSqlSynConstraintType;
    FDetail: TSqlSynConstraintDetail;
    FAttributes: TSqlSynConstraintAttributes;
  public
    function TreeAsText: string; override;
  published
    property ConstraintType: TSqlSynConstraintType read FConstraintType write FConstraintType;
    property Detail: TSqlSynConstraintDetail read FDetail write FDetail;
    property Attributes: TSqlSynConstraintAttributes read FAttributes write FAttributes;
  end;

  TSqlSynTableConstraint = class(TSqlSynConstraint)
  private
    FColumns: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property Columns: TSqlSynList read FColumns write FColumns;
  end;

  TSqlSynConstraintDetailType = (
    cdtNotNull,
    cdtUnique,
    cdtPrimaryKey,
    cdtReferences
    //cdtCheck TODO - omitted for the moment.
    ) ;

  TSqlSynConstraintDetail = class(TSQLSynStructural)
  private
    FDetailType: TSqlSynConstraintDetailType;
  public
    function TreeAsText: string; override;
  published
    property DetailType: TSqlSynConstraintDetailType read FDetailType write FDetailType;
  end;

  TSqlSynMatchType = (
    mtUnspec,
    mtFull,
    mtPartial
  );

  TSqlSynRefAction = class;

  //This detail used for foreign keys.
  TSqlSynReferencesConstraintDetail = class(TSqlSynConstraintDetail)
  private
    FReferencesTable: TSqlSynIdent;
    FReferencesColumns: TSqlSynList;
    FMatchType: TSqlSynMatchType;
    FRefAction: TSqlSynRefAction;
  public
    function TreeAsText: string; override;
  published
    property MatchType: TSqlSynMatchType read FMatchType write FMatchType;
    property ReferencesTable: TSqlSynIdent read FReferencesTable write FReferencesTable;
    property ReferencesColumns: TSqlSynList read FReferencesColumns write FReferencesColumns;
    property RefAction: TSqlSynRefAction read FRefAction write FRefAction;
  end;

  TSqlSynDeferrable = (
    ssdUnspec,
    ssdNotDeferrable,
    ssdDeferrable
  );

  TSqlSynInitDeferred = (
    sidUnspec,
    sidNotInitDeferred,
    sidInitDeferred
  );

  TSqlSynConstraintAttributes = class(TSqlSynStructural)
  private
    FDeferrable: TSqlSynDeferrable;
    FInitDeferred: TSqlSynInitDeferred;
  public
    function TreeAsText: string; override;
  published
    property Deferrable: TSqlSynDeferrable read FDeferrable write FDeferrable;
    property InitDeferred: TSqlSynInitDeferred read FInitDeferred write FInitDeferred;
  end;

  TSqlSynRefDoAction = (
    rdaNone,
    rdaCascade,
    rdaSetNull,
    rdaSetDefault
  );

  TSqlSynRefAction = class(TSqlSynStructural)
  private
    FUpdateAction: TSqlSynRefDoAction;
    FDeleteAction: TSqlSynRefDoAction;
  public
    function TreeAsText: string; override;
  published
    procedure MergeWith(Other: TSqlSynRefAction);
    property UpdateAction: TSqlSynRefDoAction read FUpdateAction write FUpdateAction;
    property DeleteAction: TSqlSynRefDoAction read FDeleteAction write FDeleteAction;
  end;

  TSqlSynUnaryOperator = class(TSqlSynExpr)
  private
    FExpr: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property Expr: TSqlSynExpr read FExpr write FExpr;
  end;

  //Postfix interval qualifier, e.g. (a - b) DAY TO SECOND.
  //Expr is the operand.
  TSqlSynIntervalQualifierOperator = class(TSqlSynUnaryOperator)
  private
    FQualifier: TSQLSynIntervalQualifier;
  public
    function ExprText: string; override;
  published
    property Qualifier: TSQLSynIntervalQualifier read FQualifier write FQualifier;
  end;

  //Only takes one expr, needs other class for type info
  //either Id (name) or TSqlSynType
  TSqlSynCastOperator = class(TSqlSynUnaryOperator)
  private
    FCastType: TSqlSynNode;
  public
    function ExprText: string; override;
  published
    property CastType: TSqlSynNode read FCastType write FCastType;
  end;

  TSqlSynBinaryOperator = class(TSqlSynExpr)
  private
    FLeft: TSqlSynExpr;
    FRight: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property Left: TSqlSynExpr read FLeft write FLeft;
    property Right: TSqlSynExpr read FRight write FRight;
  end;

  TSqlSynCompOp = (
    coEquals,
    coNotEquals,
    coLessThan,
    coGreaterThan,
    coLessThanOrEq,
    coGreaterThanOrEq
  );


  TSqlRowValConstructor = class(TSqlSynExpr)
    //Nothing required here at the moment.
  public
    function ExprText: string; override;
  end;

  TSqlTableValConstructor = class(TSqlSynExpr)
    //Nothing required here at the moment.
  public
    function ExprText: string; override;
  end;

  TSqlSynParameterSpec = class(TSqlSynExpr)
  private
    FParamName: TSqlSynIdent;
    FIndicator: TSqlSynIdent;
  public
    function ExprText: string; override;
  published
    property ParamName: TSqlSynIdent read FParamName write FParamName;
    property Indicator: TSqlSynIdent read FIndicator write FIndicator;
  end;

  TSqlSynSetFunctionType = (
    ssfAvg,
    ssfMin,
    ssfMax,
    ssfSum,
    ssfCount);

  TSqlSynSetFunctionQuantifier = (
    ssqNone,
    ssqWildCard,
    ssqDistinct,
    ssqAll
  );

  TSqlSynSetFunction = class(TSqlSynExpr)
  private
    FSetFunctionType: TSqlSynSetFunctionType;
    FQuantifier: TSqlSynSetFunctionQuantifier;
    FExpr: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property SetFunctionType: TSqlSynSetFunctionType read FSetFunctionType write FSetFunctionType;
    property Quantifier: TSqlSynSetFunctionQuantifier read FQuantifier write FQuantifier;
    property Expr: TSqlSynExpr read FExpr write FExpr;
  end;

  TSqlSynQueryBinary = class(TSqlSynExpr)
  private
    FCorrespondingSpec: boolean;
    FAll: boolean;
    FLeft: TSqlSynExpr; //TODO - Diff class type for query exprs?
    FRight: TSqlSynExpr;
    FCorresponding: TSqlSynList;
  public
    function ExprText: string; override;
  published
    //For ExprText, CORRESPONDING given (Corresponding holds the BY list, if any).
    property CorrespondingSpec: boolean read FCorrespondingSpec write FCorrespondingSpec;
    property Left: TSqlSynExpr read FLeft write FLeft;
    property Right: TSqlSynExpr read FRight write FRight;
    property All: boolean read FAll write FAll;
    property Corresponding: TSqlSynList read FCorresponding write FCorresponding;
  end;

  TSqlSynSelectList = class(TSqlSynStructural)
  private
    FWildcard: boolean;
  public
    function TreeAsText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
      property Wildcard: boolean read FWildcard write FWildcard;
  end;

  TSqlSynQuerySelect = class(TSqlSynExpr)
  private
    FImplicitJoinQuery: boolean;
    FQuantifier: TSqlSynSetFunctionQuantifier;
    FSelectList: TSqlSynSelectList;
    //TODO - Class types for these??
    FFrom: TSqlSynList;
    FWhere: TSqlSynExpr;
    FGroupBy: TSqlSynList;
    FHaving: TSqlSynExpr;

    FEvalLocalSymTab: TSqlSymTab;
  protected
    function GetSymTab: TSqlSymTab; override;
    procedure SetSymTab(Tab: TSqlSymTab); override;
  public
    function SelectHeadSql: string;
    function TableExprSql: string;
    function ExprText: string; override;

    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    //Built for a bare joined table used as a query (SELECT * FROM <join>).
    property ImplicitJoinQuery: boolean read FImplicitJoinQuery write FImplicitJoinQuery;
    property Quantifier: TSqlSynSetFunctionQuantifier read FQuantifier write FQuantifier;
    property SelectList: TSqlSynSelectList read FSelectList write FSelectList;
    property From: TSqlSynList read FFrom write FFrom;
    property Where: TSqlSynExpr read FWhere write FWhere;
    property GroupBy: TSqlSynList read FGroupBy write FGroupBy;
    property Having: TSqlSynExpr read FHaving write FHaving;
  end;

  TSqlSynDirectQueryWrapper = class(TSqlSynExpr)
  private
    FQuery: TSqlSynExpr;
    FOrderBy: TSqlSynList;
  public
    function ExprText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    property Query: TSqlSynExpr read FQuery write FQuery;
    property OrderBy: TSqlSynList read FOrderBy write FOrderBy;
  end;

  TSqlSynDerivedColumn = class(TSqlSynStructural)
  private
    FExpr: TSqlSynExpr;
    FAsClause: TSqlSynIdent;
  public
    function TreeAsText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    property Expr: TSqlSynExpr read FExpr write FExpr;
    property AsClause: TSqlSynIdent read FAsClause write FAsClause;
  end;

  TSqlSynCorrelation = class(TSQLSynExpr)
  private
    FTableLike: TSqlSynExpr;
    FCorrelationName: TSqlSynIdent;
    FColumns: TSqlSynList;
  public
    function ExprText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    property TableLike: TSqlSynExpr read FTableLike write FTableLike;
    property CorrelationName: TSqlSynIdent read FCorrelationName write FCorrelationName;
    property Columns: TSqlSynList read FColumns write FColumns;
  end;

  TSqlSynJoinType = (
    jtInner,
    jtLeft,
    jtRight,
    jtFull,
    jtCross,
    jtUnion );

  TSqlSynJoinSpecType = (
    stJoinCond,
    stNamedColsJoin
  );

  TSqlSynJoinSpec = class(TSqlSynStructural)
  private
    FSpecType: TSqlSynJoinSpecType;
    FJoinCondition: TSqlSynExpr;
    FColList: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property SpecType: TSqlSynJoinSpecType read FSpecType write FSpecType;
    property JoinCondition: TSqlSynExpr read FJoinCondition write FJoinCondition;
    property ColList: TSqlSynList read FColList write FColList;
  end;

  TSqlSynJoinBinary = class(TSqlSynExpr)
  private
    FJoinType: TSqlSynJoinType;
    FOuter: boolean;
    FNatural: boolean;
    FLeft: TSqlSynExpr;
    FRight: TSqlSynExpr;
    FSpec: TSqlSynJoinSpec;
  public
    function ExprText: string; override;
  published
    property Left: TSqlSynExpr read FLeft write FLeft;
    property Right: TSqlSynExpr read FRight write FRight;
    property JoinType: TSqlSynJoinType read FJoinType write FJoinType;
    property Outer: boolean read FOuter write FOuter;
    property Natural: boolean read FNatural write FNatural;
    property Spec: TSqlSynJoinSpec read FSpec write FSpec;
  end;

  TSqlSynExplicitTable = class(TSqlSynExpr)
  private
    FTableName: TSqlSynIdent;
  public
    function ExprText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    property TableName: TSqlSynIdent read FTableName write FTableName;
  end;

  TSqlSynCaseAbbrType = (
    scetNullif,
    scetCoalesce);

  TSqlSynCaseAbbr = class(TSQlSynExpr)
  private
    FCaseType: TSqlSynCaseAbbrType;
    FFirstExpr, FLastExpr: TSqlSynExpr;
    FList: TSqlSynList;
  public
    function ExprText: string; override;
  published
    property CaseType: TSqlSynCaseAbbrType read FCaseType write FCaseType;
    property FirstExpr: TSqlSynExpr read FFirstExpr write FFirstExpr;
    property LastExpr: TSqlSynExpr read FLastExpr write FLastExpr;
    property List: TSqlSynList read Flist write FList;
  end;

  TSqlSynSimpleSearchedCaseType = (
    sscetSimple,
    sscetSearched
  );

  TSqlSynSimpleSearchedCase = class(TSqlSynExpr)
  private
    FSSCaseType: TSqlSynSimpleSearchedCaseType;
    FOperand: TSqlSynExpr;
    FWhenClauses: TSqlSynList;
    F_Else: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property SSCaseType: TSqlSynSimpleSearchedCaseType read FSSCaseType write FSSCaseType;
    property Operand: TSqlSynExpr read FOperand write FOperand;
    property WhenClauses: TSqlSynList read FWhenClauses write FWhenClauses;
    property _Else: TSqlSynExpr read F_Else write F_Else;
  end;

  TSqlSynSimpleCaseWhen = class(TSqlSynStructural)
  private
    FComparatorOrSearched: TSqlSynExpr;
    F_When: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    property ComparatorOrSearched: TSqlSynExpr
      read FComparatorOrSearched write FComparatorOrSearched;
    property _When: TSqlSynExpr read F_When write F_When;
  end;


  TSqlSynNumericFunctionType = (
    nfPosition,
    nfExtract,
    nfLength
  );

  TSqlSynLengthFuncSubtype = (
    lfsChar,
    lfsOctet,
    lfsBit
  );

  TSQLSynUnaryNumericFunction = class(TSQLSynExpr)
  private
    FFuncType: TSqlSynNumericFunctionType;
    FLengthSubtype: TSqlSynLengthFuncSubtype;
    FExpr: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property Expr: TSqlSynExpr read FExpr write FExpr;
    property FuncType: TSqlSynNumericFunctionType read FFuncType write FFuncType;
    property LengthSubtype: TSqlSynLengthFuncSubtype read FLengthSubtype write FLengthSubtype;
  end;

  TSqlSynExtractFunction = class(TSQLSynUnaryNumericFunction)
  private
    FExtractField: TSQLSynQualField;
  public
    function ExprText: string; override;
  published
    property ExtractField: TSQLSynQualField read FExtractField write FExtractField;
  end;

  TSqlSynBinaryNumericFunction = class(TSQLSynUnaryNumericFunction)
  private
    FSecondExpr: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property SecondExpr: TSqlSynExpr read FSecondExpr write FSecondExpr;
  end;

  TSqlSynCharFuncType = (
    cfsSubString,
    cfsFold,
    //Form of use conversions not supported, UTF-8 should be good enough.
    //Translations not supported.
    cfsTrim,
    cfsTrimChar,
    cfsTrimSpec
  );

  TSqlSynFoldType = (
    sftUpper, sftLower);

  TSqlSynCharacterFunction = class(TSqlsynExpr)
  private
    FFuncType: TSqlSynCharFuncType;
    FFoldType : TSqlSynFoldType;
    FFirst: TSqlSynNode;
    FSecond, FThird: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property FuncType: TSqlSynCharFuncType read FFuncType write FFuncType;
    property FoldType: TSqlSynFoldType read FFoldType write FFoldType;
    property First: TSqlSynNode read FFirst write FFirst;
    property Second: TSqlSynExpr read FSecond write FSecond;
    property Third: TSqlSynExpr read FThird write FThird;
  end;

  TSqlSynSpecificationType = (
    sstNull,
    sstDefault
  );

  TSqlSynSpecification = class(TSqlSynExpr)
  private
    FSpecType: TSqlSynSpecificationType;
  public
    function ExprText: string; override;
  published
    property SpecType: TSqlSynSpecificationType read FSpecType write FSpecType;
  end;

  TSqlSynTrimType = (
    sttLeading,
    sttTrailing,
    sttBoth
  );

  TSqlSynTrimSpecification = class(TSqlSynStructural)
  private
    FSpecType: TSqlSynTrimType;
  public
    function TreeAsText: string; override;
  published
    property SpecType: TSqlSynTrimType read FSpecType write FSpecType;
  end;

  //TODO - Note down which are 2V, 3V, 4V predicates.
  TSqlSynPredicateType = (
    sptComparisonPredicate,
    sptQuantifiedComparisonPredicate,
    sptBetweenPredicate,
    sptNotBetweenPredicate,
    sptInPredicate,
    sptNotInPredicate,
    sptLikePredicate,
    sptNotLikePredicate,
    sptUniquePredicate,
    sptExistsPredicate,
    sptMatchPredicate,
    sptOverlapspredicate,
    sptNullPredicate,
    sptNotNullPredicate
  );

  TSqlSynPredicate = class(TSqlSynExpr)
  private
    FPredicateType: TSqlSynPredicateType;
  public
  published
    property PredicateType: TSqlSynPredicateType read FPredicateType write FPredicateType;
  end;

  TSqlSyn1VPredicate = class(TSqlSynPredicate)
  private
    FExpr: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property Expr: TSqlSynExpr read FExpr write FExpr;
  end;

  TSqlSynInPredicate = class(TSqlSyn1vPredicate)
  private
    FInList: TSqlSynNode; //Can be value list or query expr.
  public
    function ExprText: string; override;
  published
    property InList: TSqlSynNode read FInList write FInList;
  end;

  TSqlSyn2VPredicate = class(TSqlSynPredicate)
  private
    FLeft: TSqlSynExpr;
    FRight: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property Left: TSqlSynExpr read FLeft write FLeft;
    property Right: TSqlsynExpr read FRight write FRight;
  end;

  TSqlSynComparisonPredicate = class(TSqlSyn2VPredicate)
  private
    FCompOp: TSqlSynCompOp;
  public
    function ExprText: string; override;
  published
    property CompOp: TSqlSynCompOp read FCompOp write FCompOp;
  end;

  TSqlQuantifierType = (
    sqtAll,
    sqtSome,
    sqtAny);

  TSqlSynQuantComparisonPredicate = class(TSQLSynComparisonPredicate)
  private
    FQuantifier: TSqlQuantifierType;
  public
    function ExprText: string; override;
  published
    property Quantifier: TSqlQuantifierType read FQuantifier write FQuantifier;
  end;

  TSqlSynUniqueOpt =
    (suoNone, suoUnique) ;

  TSqlSynPartialOpt =
    (spoNone, spoPartial, spoFull) ;

  TSqlSynMatchPredicate = class(TSqlSyn2VPredicate)
  private
    FUniqueOpt: TSqlSynUniqueOpt;
    FPartialOpt: TSqlSynPartialOpt;
  public
    function ExprText: string; override;
  published
    property UniqueOpt: TSqlSynUniqueOpt read FUniqueOpt write FUniqueOpt;
    property PartialOpt: TSqlSynpartialOpt read FPartialOpt write FPartialOpt;
  end;

  TSqlSyn3VPredicate = class(TSqlSynPredicate)
  private
    FLeft: TSqlSynExpr;
    FMiddle: TSqlSynExpr;
    FRight: TSqlSynExpr;
  public
    function ExprText: string; override;
  published
    property Left: TSqlSynExpr read FLeft write FLeft;
    property Middle: TSqlSynExpr read FMiddle write FMiddle;
    property Right: TSqlsynExpr read FRight write FRight;
  end;

  TSqlSyn4VPredicate = class(TSqlSynPredicate)
  private
    FLeft: TSqlSynExpr;
    FM1: TSqlSynExpr;
    FM2: TSqlSynExpr;
    FRight: TSqlSynExpr;
  public
  published
    property Left: TSqlSynExpr read FLeft write FLeft;
    property M1: TSqlSynExpr read FM1 write FM1;
    property M2: TSqlSynExpr read FM2 write FM2;
    property Right: TSqlsynExpr read FRight write FRight;
  end;

  TSqlSynTruthValue = class(TSqlSynLiteral)
  private
    FTruthValue: TSqlSynTruth;
  public
    function ExprText: string; override;
  published
    property TruthValue: TSqlSynTruth read FTruthValue write FTruthValue;
  end;

  TSqlSynUpdatability = class;

  TSqlSynDeclCursor = class(TSQLSynCreateOrDecl)
  private
    FInsensitive: boolean;
    FScroll: boolean;
    FQuery: TSqlSynExpr;
    FOrderBy: TSqlSynList;
    FUpdatability: TSqlSynUpdatability;
  public
    function TreeAsText: string; override;
  published
    property Insensitive: boolean read FInsensitive write FInsensitive;
    property Scroll: boolean read FScroll write FScroll;
    property Query: TSqlSynExpr read FQuery write FQuery;
    property OrderBy: TSqlSynList read FOrderBy write FOrderBy;
    property Updatability: TSqlSynUpdatability read FUpdatability write FUpdatability;
  end;

  TSqlSynOrderingSpecType = (
    ostNone,
    ostAscending,
    ostDescending);

  TSqlSynSortSpecification = class(TSqlSynNamedStructural)
  private
    FSortKey: TSqlSynNode;
    FOrderingSpecType: TSqlSynOrderingSpecType;
  public
    function TreeAsText: string; override;
  published
    property SortKey: TSqlSynNode read FSortKey write FSortKey;
    property OrderingSpecType: TSqlSynOrderingSpecType
      read FOrderingSpecType write FOrderingSpecType;
  end;

  TSqlSynUpdatability = class(TSqlSynStructural)
  private
    FColumns: TSqlSynList;
    FForUpdate: boolean;
  public
    function TreeAsText: string; override;
  published
    property Columns: TSqlSynList read FColumns write FColumns;
    property ForUpdate: boolean read FForUpdate write FForUpdate;
  end;

  TSqlSynProcedure = class(TSqlSynNamedStructural)
  private
    FParamDecls: TSqlSynList;
    FStatement: TSQLSynStructural;
  public
    function TreeAsText: string; override;
  published
    property ParamDecls: TSqlSynList read FParamDecls write FParamDecls;
    property Statement: TSQLSynStructural read FStatement write FStatement;
  end;

  //Separate from parameter specification or any other sort ...
  TSqlSynParameterDecl = class(TSqlSynNamedStructural)
  private
    FDataType: TSqlSynType;
  public
    function TreeAsText: string; override;
  published
    property DataType: TSqlSynType read FDataType write FDataType;
  end;

  TSqlSynStatusParamDecl = class(TSqlSynStructural)
  private
    FSqlCode: boolean;
    FSqlState: boolean;
  public
    function TreeAsText: string; override;
  published
    property SqlCode: boolean read FSQlCode write FSqlCode;
    property SqlState: boolean read FSQLState write FSqlState;
  end;

  TSqlSynSchema = class(TSqlSynCreateOrDecl)
  private
    FAuthorization: TSQLSynIdent;
    FElements: TSqlSynList;
    FSymTab: TSqlSymTab;
  protected
    function GetSymTab: TSqlSymTab; override;
    procedure SetSymTab(Tab: TSqlSymTab); override;
  public
    destructor Destroy; override;

    function TreeAsText: string; override;
  published
    property Authorization: TSQLSynIdent read FAuthorization write FAuthorization;
    property Elements: TSqlSynList read FElements write FElements;
  end;

  TSqlSynDomain = class(TSqlSynCreateOrDecl)
  private
    FDataType: TSQLSynType;
    F_Default: TSQLSynLiteral;
    FConstraint: TSqlSynConstraint;
  public
    function TreeAsText: string; override;
  published
    property DataType: TSQLSynType read FDataType write FDataType;
    property _Default: TSQLSynLiteral read F_Default write F_Default;
    property Constraint: TSqlSynConstraint read FConstraint write FConstraint; //TODO - Allowable constraints?
  end;

  TSqlSynViewCheckOption = (
    vcoNone,
    vcoCheck,
    vcoCascadedCheck,
    vcoLocalCheck
  );

  TSqlSynView = class(TSqlSynCreateOrDecl)
  private
    FColumnList: TSqlSynList;
    FQueryExpr: TSqlSynExpr;
    FViewCheck: TSqlSynViewCheckOption;
  public
    function TreeAsText: string; override;
  published
    property ColumnList: TSqlSynList read FColumnList write FColumnList;
    property QueryExpr: TSqlSynExpr read FQueryExpr write FQueryExpr;
    property ViewCheck: TSqlSynViewCheckOption read FViewcheck write FViewCheck;
  end;

  TSqlSynMiscStatementType = (
    smstGrant,
    smstRevoke,
    smstStartTransaction,
    smstSetTransaction,
    smstSetConstraintsMode,
    smstCommit,
    smstRollback,
    smstConnect,
    smstSetConnection,
    smstDisconnect,
    smstSessionSet
  );

  TSqlSynMiscStatement = class(TSqlSynStructural)
  private
    FMiscStatementType: TSqlSynMiscStatementType;
  public
  published
    property MiscStatementType: TSqlSynMiscStatementType read FMiscStatementType write FMiscStatementType;
  end;

  TSqlSynGrantStatement = class(TSqlSynMiscStatement)
  private
    FObjectKind: string;
    FPrivs: TSqlSynNode;
    FObjectName: TSqlSynIdent;
    FGranteeList: TSqlSynList;
    FGrantOption: boolean;
  public
    function ObjectSql: string;
    function TreeAsText: string; override;
  published
    //Object type keyword before ObjectName: empty for a table, DOMAIN etc.
    property ObjectKind: string read FObjectKind write FObjectKind;
    property Privs: TSqlSynNode read FPrivs write FPrivs;
    property ObjectName: TSqlSynIdent read FObjectName write FObjectName;
    property GranteeList: TSqlSynList read FGranteeList write FGranteeList;
    property GrantOption: boolean read FGrantOption write FGrantOption;
  end;


  TSqlSynPrivType = (
    ssptAll,
    ssptSelect,
    ssptDelete,
    ssptInsert,
    ssptUpdate,
    ssptReferences,
    ssptUsage
  );

  TSqlSynPriv = class(TSqlSynStructural)
  private
    FPriv: TSqlSynPrivType;
    FColList: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property Priv: TSqlSynPrivType read FPriv write FPriv;
    property ColumnList: TSqlSynList read FColList write FColList;
  end;

  TSqlSynAssertion = class(TSQLSynCreateOrDecl)
  private
    FSearchCondition: TSqlSynExpr;
    FAttributes: TSqlSynConstraintAttributes;
  public
    function TreeAsText: string; override;
  published
    property SearchCondition: TSqlSynExpr read FSearchCondition write FSearchCondition;
    property Attributes: TSqlSynConstraintAttributes read FAttributes write FAttributes;
  end;

  TSQLSynAlter = class(TSQLSynNamedStructural)
  private
    FType: TSQlSynCreateOrDeclType;
  public
  published
    property AlterType: TSQlSynCreateOrDeclType read FType write FType;
  end;

  TSqlSynDropPropagation = (
    sdpRestrict,
    sdpCascade );

  TSQLSynDrop = class(TSQLSynNamedStructural)
  private
    FType: TSQlSynCreateOrDeclType;
  public
  published
    property DropType: TSQlSynCreateOrDeclType read FType write FType;
  end;

  TSqlSynDropEntity = class(TSqlSynDrop)
  private
    FPropagation: TSqlSynDropPropagation;
  public
    function TreeAsText: string; override;
  published
    property Propagation: TSqlSynDropPropagation read FPropagation write FPropagation;
  end;

  TSqlSynAlterTableAction = class;

  TSqlSynAlterTable = class(TSqlSynAlter)
  private
    FAction: TSqlSynAlterTableAction;
  public
    function TreeAsText: string; override;
  published
    property Action: TSqlSynAlterTableAction read FAction write FAction;
  end;

  TSqlSynAlterTableActionType = (
    atatAddCol,
    atatAlterColSetDefault,
    atatAlterColDropDefault,
    atatDropCol,
    atatAddCons,
    atatDropCons );

  TSqlSynAlterTableAction = class(TSqlSynStructural)
  private
    FActionType: TSqlSynAlterTableActionType;
  public
  published
    property ActionType: TSqlSynAlterTableActionType
      read FActionType write FActionType;
  end;

  TSqlSynAlterColDef = class(TSqlSynAlterTableAction)
  private
    FColName: TSqlSynIdent;
    FColDef: TSqlSynColDef;
    FDefaultClause: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    procedure PropagateNameUp;
    property ColName: TSqlSynIdent read FColname write FColName;
    property ColDef: TSqlSynColDef read FColDef write FColDef;
    property DefaultClause: TSqlSynExpr read FDefaultClause write FDefaultClause;
  end;

  TSqlSynDropTableComponent = class(TSqlSynAlterTableAction)
  private
    FName: TSqlSynIdent;
    FPropagation: TSqlSynDropPropagation;
  public
    function TreeAsText: string; override;
  published
    property Name: TSqlSynIdent read Fname write FName;
    property Propagation: TSqlSynDropPropagation read FPropagation write FPropagation;
  end;

  TSqlSynAddTableConstraint = class(TSqlSynAlterTableAction)
  private
    FName: TSqlSynIdent;
    FConstraint: TSqlSynConstraint;
  public
    function TreeAsText: string; override;
  published
    procedure PropagateNameUp;
    property Name: TSqlSynIdent read FName write FName;
    property Constraint: TSqlSynConstraint read FConstraint write FConstraint;
  end;

  TSqlSynRevokeStatement = class(TSqlSynGrantStatement)
  private
    FPropagation: TSqlSynDropPropagation;
  public
    function TreeAsText: string; override;
  published
    property Propagation: TSqlSynDropPropagation read FPropagation write FPropagation;
  end;

  TSqlSynAlterDomainAction = class;

  TSqlSynAlterDomain = class(TSqlSynAlter)
  private
    FAction: TSqlSynAlterDomainAction;
  public
    function TreeAsText: string; override;
  published
    property Action: TSqlSynAlterDomainAction read FAction write FAction;
  end;

  TSqlSynAlterDomainActionType = (
    adatAlterSetDefault,
    adatAlterDropDefault,
    adatAddCons,
    adatDropCons );

  TSqlSynAlterDomainAction = class(TSqlSynStructural)
  private
    FActionType: TSqlSynAlterDomainActionType;
  public
    function TreeAsText: string; override;
  published
    property ActionType: TSqlSynAlterDomainActionType
      read FActionType write FActionType;
  end;

  TSqlSynSetDomainDefaultAction = class(TSqlSynAlterDomainAction)
  private
    FDefaultClause: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    property DefaultClause: TSQLSynExpr read FDefaultClause write FDefaultClause;
  end;

  TSqlSynAddDomainConstraintAction = class(TSqlSynAlterDomainAction)
  private
    FName: TSqlSynIdent;
    FConstraint: TSqlSynConstraint;
  public
    function TreeAsText: string; override;
    procedure PropagateNameUp;
  published
    property Name: TSqlSynIdent read FName write FName;
    property Constraint: TSqlSynConstraint read FConstraint write FConstraint;
  end;

  TSqlSynDropDomainConstraint = class(TSqlSynAlterDomainAction)
  private
    FName: TSqlSynIdent;
  public
    function TreeAsText: string; override;
  published
    property Name: TSqlSynIdent read Fname write FName;
  end;

  TSqlSynDmlCursorType = (
    sdcOpen,
    sdcFetch,
    sdcClose,
    sdcDeletePositioned,
    sdcUpdatePositioned
  );

  TSqlSynDmlCursor = class(TSqlSynStructural)
  private
    FDmlCursorType: TSqlSynDmlCursorType;
    FCursorName: TSqlSynIdent;
  public
    function TreeAsText: string; override;
  published
    property DmlCursorType: TSqlSynDmlCursorType read FDmlCursorType write FDmlCursorType;
    property CursorName: TSqlSynIdent read FCursorName write FCursorName;
  end;

  TSqlSynFetchOrientation = class;

  TSqlSynDmlCursorFetch = class(TSqlSynDmlCursor)
  private
    FOrientation: TSqlSynFetchOrientation;
    FFetchTarget: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property Orientation: TSqlSynFetchOrientation read FOrientation write FOrientation;
    property FetchTarget: TSqlSynList read FFetchTarget write FFetchTarget;
  end;

  TSqlSynFetchOrientDir = (
    sfdNext,
    sfdPrior,
    sfdFirst,
    sfdLast,
    sfdAbsolute,
    sfdRelative
  );

  TSqlSynFetchOrientation = class(TSqlSynStructural)
  private
    FFetchOrientDir: TSqlSynFetchOrientDir;
    FValSpec: TSqlSynNode;
  public
    function TreeAsText: string; override;
  published
    property FetchOrientDir: TSqlSynFetchOrientDir read FFetchOrientDir write FFetchOrientDir;
    property ValSpec: TSqlSynNode read FValSpec write FValSpec;
  end;

  TSqlSynDmlNoCursorType = (
    sdnSelectToTarget,
    sdnDeleteSearched,
    sdnInsert,
    sdnUpdateSearched
  );

  TSqlSynDmlNoCursor = class(TSqlSynStructural)
  private
    FDmlNoCursorType: TSqlSynDmlNoCursorType;
  public
  published
    property DmlNoCursorType: TSqlSynDmlNoCursorType read FDmlNoCursorType write FDmlNoCursorType;
  end;

  TSqlSynDmlSelectToTarget = class(TSqlSynDmlNoCursor)
  private
    FSelectExpr: TSqlSynExpr;
    FTargetList: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property SelectExpr: TSQLSynExpr read FSelectExpr write FSelectExpr;
    property TargetList: TSqlSynList read FTargetList write FTargetList;
  end;

  TSqlSynDmlDeletePositioned = class(TSqlSynDmlCursor)
  private
    FTable: TSqlSynIdent;
  public
    function TreeAsText: string; override;
  published
    property Table: TSqlSynIdent read FTable write FTable;
  end;

  TSqlSynDmlDeleteSearched = class(TSqlSynDmlNoCursor)
  private
    FTable: TSqlSynIdent;
    FWhere: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    property Table: TSqlSynIdent read FTable write FTable;
    property Where: TSqlSynExpr read FWhere write FWhere;
  end;

  TSqlSynDmlInsert = class(TSqlSynDmlNoCursor)
  private
    FTable: TSqlSynIdent;
    FColList: TSqlSynList;
    FQuery: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    property Table: TSqlSynIdent read FTable write FTable;
    property ColList: TSqlSynList read FColList write FColList;
    property Query: TSqlSynExpr read FQuery write FQuery;
  end;

  TSqlSynDmlCursorUpdate = class(TSqlSynDmlCursor)
  private
    FTable: TSqlSynIdent;
    FSetClauseList: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property Table: TSqlSynIdent read FTable write FTable;
    property SetClauseList: TSqlSynList read FSetClauseList write FSetClauseList;
  end;

  TSqlSynDmlSetClause = class(TSqlSynStructural)
  private
    FColName: TSqlSynIdent;
    FUpdateSource: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    property ColName: TSqlSynIdent read FColName write FColName;
    property UpdateSource: TSqlSynExpr read FUpdateSource write FUpdateSource;
  end;

  TSqlSymDmlUpdateSearched = class(TSqlSynDmlNoCursor)
  private
    FTable: TSqlSynIdent;
    FSetClauseList: TSqlSynList;
    FWhereClause: TSqlSynExpr;
  public
    function TreeAsText: string; override;
  published
    property Table: TSqlSynIdent read FTable write FTable;
    property SetClauseList: TSqlSynList read FSetClauseList write FSetClauseList;
    property WhereClause: TSqlSynExpr read FWhereClause write FWhereClause;
  end;

  TSqlSynSetTransactionStatement = class(TSqlSynMiscStatement)
  private
    FModeList: TSqlSynList;
  public
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
    function TreeAsText: string; override;
  published
    property ModeList: TSqlSynList read FModeList write FModeList;
  end;

  TSqlSynStartTransactionStatement = class(TSqlSynSetTransactionStatement)
  public
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
    function TreeAsText: string; override;
  end;

  TTransactionModeType = (
    tmtIsolation,
    tmtAccessType,
    tmtDiagnosticSize
  );

  TTransactionIsoVal = (
    tivReadUncommited,
    tivReadComitted,
    tivReadRepeatable,
    tivSnapshot,
    tivSerializable);

  TTransactionRWVal = (
    trwReadOnlyShared,
    trwReadOnlyExclusive,
    trwReadWriteShared,
    trwReadWriteExclusive
  );

  TTransactionMode = class(TSqlSynStructural)
  private
    FModeType: TTransactionModeType;
    FIsoVal: TTransactionIsoVal;
    FRWVal: TTransactionRWVal;
    FDiagSize: TSqlSynNode;
  public
    function TreeAsText: string; override;
  published
    property ModeType: TTransactionModeType read FModeType write FModeType;
    property IsoVal: TTransactionIsoVal read FIsoVal write FIsoVal;
    property RWVal: TTransactionRWVal read FRWVal write FRWVal;
    property DiagSize: TSqlSynNode read FDiagSize write FDiagSize;
  end;

  //No constraint name list means ALL.
  TSqlSynSetConstraintsModeStatement = class(TSqlSynMiscStatement)
  private
    FImmediate: boolean;
    FConstraintNameList: TSqlSynList;
  public
    function TreeAsText: string; override;
  published
    property Immediate: boolean read FImmediate write FImmediate;
    property ConstraintNameList: TSqlSynList read FConstraintNameList write FConstraintNameList;
  end;

  TSqlSynCommitRollbackStatement = class(TSqlSynMiscStatement)
  private
    FCommit: boolean;
  public
    function TreeAsText: string; override;
  published
    property Commit: boolean read FCommit write FCommit;
  end;

  TSqlSynConnectionStatement = class(TSqlSynMiscStatement)
  private
    FConnectionName: TSqlSynNode;
  public
  published
    property ConnectionName: TSqlSynNode read FConnectionName write FConnectionName;
  end;

  TSqlSynConnectStatement = class(TSqlSynConnectionStatement)
  private
    FServerName: TSqlSynNode;
    FUserName: TSqlSynNode;
  public
    function TreeAsText: string; override;
  published
    property ServerName: TSqlSynNode read FServerName write FServerName;
    property UserName: TSqlSynNode read FUserName write FUserName;
  end;

  TSqlSynDisconnectContext = (
    ssdDefault, //Must be first: DISCONNECT DEFAULT arrives as NIL.
    ssdAll,
    ssdCurrent,
    ssdSpecified
  );

  TSqlSynDisconnectStatement = class(TSqlSynConnectionStatement)
  private
    FConns: TSqlSynDisconnectContext;
  public
    function TreeAsText: string; override;
  published
    property Conns: TSqlSynDisconnectContext read FConns write FConns;
  end;

  TSqlSynSessionSetType = (
    ssstCatalog,
    ssstSchema,
    ssstNames,
    ssstAuth
  );

  TSqlSynSessionSetStatement = class(TSqlSynMiscStatement)
  private
    FSessionSetType: TSqlSynSessionSetType;
    FValueSpec: TSQLSynExpr;
  public
    function TreeAsText: string; override;
  published
    property SessionSetType: TSqlSynSessionSetType read FSessionSetType write FSessionSetType;
    property ValueSpec: TSQLSynExpr read FValueSpec write FValueSpec;
  end;

//No more RTTI decls.
{$IFNDEF SQLSYN_M_WAS_ON}
  {$M-}
{$ENDIF}
{$UNDEF SQLSYN_M_WAS_ON}


implementation

uses
  DLList, TypInfo, MemDB2Api;

type
  TSqlRelationInternals = class(TSqlRelation)
  protected
  end;

const
  S_INSERTING_NIL_CHILD = 'Trying to insert a NIL node into tree structure.';
  S_INTERNAL_NODE = 'AST contains compiler internal nodes. Should have been removed by now.';
  S_RTTI_COPY_REQUIRES_IDENTICAL_CLASSES = 'RTTI Copying mechanism requires identical classes.';
  S_GET_IDX_FROM_OBJECT_NOT_FOUND = 'Could not find child object in list (Idx from object).';
  S_GET_OBJECT_FROM_IDX_NOT_FOUND = 'List too short (Object from idx).';
  S_RTTI_COPY_PROPTYPE_UNSUPP = 'Unsupported property type: ';
  S_RTTI_COPY_UNKNOWN_PROPTYPE = 'Unknown property type.';
  S_RTTI_COPY_UNDEFINED_PROPTYPE = 'Undefined property type.';
  S_RTTI_CANNOT_COPY_READONLY_PROPERTY = 'Property is readonly, cannot copy it.';
  S_EVAL_NOT_IMPL = 'Eval not defined for this node: ';
  S_NO_PARENT = 'Unparented node: ';
  S_NO_RESULT_MERGE_DEFINED = 'No default merge for list results.';
  S_TRANSACTION_ALREADY = 'Cannot start transaction: Already in one! ';
  S_TRANSACTION_SET_ALREADY = 'Cannot set transaction mode(s), in a transaction at the moment';
  S_TOP_LEVEL_UNKNOWN = 'Unknown top level object.';
  S_TOP_LEVEL_UNKNOWN_MODE = 'Top level: unknown eval mode.';
  S_BAD_TRANSACTION_MODES = 'Bad transaction modes.';
  S_UNABLE_DETERMINE_TXION_BEHAVIOUR = 'Unable to determine autostart/autocommit for statement.';
  S_SELECT_UNKNOWN_MODE = 'Select statement: unknown eval mode';
  S_EXPLICIT_TABLE_UNKNOWN_MODE = 'Explicit table: unknown eval mode';
  S_IDENT_UNKNOWN_MODE = 'Identifier: unknown eval mode';
  S_TOP_LEVEL_NO_ENCLOSING_SYMTAB = 'Enclosing symtab: Called on top level node!';
  S_SYMTAB_FIND_UNDERFLOW = 'Enclosing symtab: search upward failed!';
  S_NO_SYMTAB_FOR_THIS_NODE = 'No symtab for this node';
  S_UNRESOLVED_IDENT = 'Unresolved identifier: ';
  S_IDENT_WRONG_TYPE = 'Identifier wrong type: ';
  S_IDENT_BAD_COL_SYMTAB = 'Local column resolution: Bad symtab.';
  S_IDENT_BAD_COLREF = 'Local column resolution: Bad column reference.';
  S_IDENT_COLREF_INTERNAL = 'Local column resolution: Internal error.';
  S_CORRELATION_UNKNOWN_MODE = 'Correlation: unknown eval mode';
  S_NO_CORRELATION_NAME = 'Correlation: No name.';
  S_BAD_CORRELATION_NAME = 'Bad correlation name: ';
  S_NO_CORRELATION_SYMTAB = 'Correlation: no symtab.';
  S_BAD_CORRELATION_SYMTAB = 'Correlation: bad symtab.';
  S_CORRELATION_BAD_COL = 'Correlation: Bad column name.';
  S_IDENT_WRAPPER_UNKNOWN_MODE = 'Ident wrapper: unknown mode';
  S_IDENT_WRAPPER_NO_SYMTAB = 'Ident wrapper: No symtab';
  S_IDENT_WRAPPER_BAD_SYMTAB = 'Ident wrapper: Bad symtab';
  S_SELECT_SYMTAB_LOOKUP_FAILED = 'Select statement: Internal symtab lookup failed.';
  S_SELECT_SYMTAB_BUILD_INTERNAL = 'Select statement: Internal symtab build error.';
  S_SELECT_LIST_UNKNOWN_MODE = 'Select list: unknown mode.';
  S_SELECT_LIST_BAD_NODE_TYPE = 'Select list: Unknown node type.';
  S_SELECT_LIST_UNKNOWN_RNAME = 'Select list: Unknown relation name.';
  S_SELECT_LIST_INTERNAL = 'Select list: internal resolve error.';
  S_DERIVED_COLUMN_UNKNOWN_MODE = 'Derived column: Unknown mode.';
  S_PREDICATE_NOT_TRUTHY = 'Predicate evaluation did not result in SQL truth value.';
  S_ORDER_BY_NOT_IMPL = 'Order by not yet implemented: ';
  S_SYMTAB_OVERWRITE_OR_DUP_CLEAR = 'Symtab overwrite or duplicate clear';

function SymbolNameToString(const SymName: TSymbolName): string;
begin
  result := string(SymName);
end;

function NodeSql(N: TSqlSynNode): string;
begin
  if Assigned(N) then
    result := N.TreeAsText
  else
    result := '';
end;

//Prefix + N + Suffix, or nothing if N is NIL.
function OptSql(const Prefix: string; N: TSqlSynNode; const Suffix: string = ''): string;
begin
  if Assigned(N) then
    result := Prefix + N.TreeAsText + Suffix
  else
    result := '';
end;

//Children of N, separated by Sep. Children with no text are skipped.
function ChildrenSql(N: TSqlSynNode; const Sep: string): string;
var
  C: TSqlSynNode;
  S: string;
begin
  result := '';
  if not Assigned(N) then
    exit;
  C := N.FirstChild;
  while Assigned(C) do
  begin
    S := C.TreeAsText;
    if S <> '' then
    begin
      if result <> '' then
        result := result + Sep;
      result := result + S;
    end;
    C := C.NextSibling;
  end;
end;

function QuoteSql(const S: string; Q: Char): string;
begin
  result := Q + StringReplace(S, Q, Q + Q, [rfReplaceAll]) + Q;
end;

//A simple value specification: an identifier there is a parameter name,
//which the grammar stores without its colon.
function ValueSpecSql(N: TSqlSynNode): string;
begin
  if N is TSqlSynIdent then
    result := ':' + N.TreeAsText
  else
    result := NodeSql(N);
end;

function CompOpSql(Op: TSqlSynCompOp): string;
begin
  case Op of
    coEquals: result := '=';
    coNotEquals: result := '<>';
    coLessThan: result := '<';
    coGreaterThan: result := '>';
    coLessThanOrEq: result := '<=';
    coGreaterThanOrEq: result := '>=';
  else
    result := '';
  end;
end;

function QualFieldSql(F: TSQLSynQualField): string;
begin
  case F of
    sqfSecond: result := 'SECOND';
    sqfMinute: result := 'MINUTE';
    sqfHour: result := 'HOUR';
    sqfDay: result := 'DAY';
    sqfMonth: result := 'MONTH';
    sqfYear: result := 'YEAR';
  else
    result := '';
  end;
end;

function PropagationSql(P: TSqlSynDropPropagation): string;
begin
  case P of
    sdpRestrict: result := 'RESTRICT';
    sdpCascade: result := 'CASCADE';
  else
    result := '';
  end;
end;

function RefDoActionSql(A: TSqlSynRefDoAction): string;
begin
  case A of
    rdaCascade: result := 'CASCADE';
    rdaSetNull: result := 'SET NULL';
    rdaSetDefault: result := 'SET DEFAULT';
  else
    result := '';
  end;
end;

{ TSQLSynNode }

function TSqlSynNode.Top: TSqlSynTopLevel;
var
  N: TSqlSynNode;
begin
  N := self;
  while Assigned(N) and Assigned(N.FContainerNode) do
    N := N.FContainerNode as TSqlSynNode;
  result := N as TSqlSynTopLevel;
end;

function TSqlSynNode.ExprTop: TSqlSYnNode;
begin
  if self is TSqlSynExpr then
  begin
    result := self;
    while result is TSqlSynExpr do
      result := result.FContainerNode as TSqlSynNode;
  end
  else
    result := nil;
end;

procedure TSqlSynNode.LParent(out List: TSqlSynList; out LParent: TSqlSynNode);
begin
  if FContainerNode is TSqlSynList then
  begin
    List := FContainerNode as TSqlSynList;
    LParent := (FContainerNode as TSqlSynNode).FContainerNode as TSqlSynNode;
  end;
end;

function TSqlSynNode.Eval(Ctxt: TSqlEvalContext): TSqlVal;
begin
  raise ESqlSynNotSupportedException.CreateCtxt(S_EVAL_NOT_IMPL + self.ClassName, self, nil);
end;

function TSqlSynNode.Clone: TSQLSynNode;
begin
  if Assigned(self) then
  begin
    if Assigned(Self.Tracker) then
      result := TSqlSynNodeClass(self.ClassType).CreateWithTracker(self.Tracker)
    else
      result := TSQLSynNodeClass(self.ClassType).Create;
    result.Assign(self);
    //No ptr fixup needed.
  end
  else
    result := nil;
end;

function TSqlSynNode.DeepClone: TSqlSynNode;
begin
  if Assigned(self) then
  begin
    if Assigned(Self.Tracker) then
      result := TSqlSynNodeClass(self.ClassType).CreateWithTracker(self.Tracker)
    else
      result := TSQLSynNodeClass(self.ClassType).Create;
    result.DeepAssign(self);
    //No ptr fixup needed.
  end
  else
    result := nil;
end;

procedure TSqlSynNode.Assign(Src: TSqlSynNode);
begin
  //Non-published internals assigned manaully.
  FNodeType := src.FNodeType;
  if ClassType <> Src.ClassType then
    raise ESQLSynException.Create(S_RTTI_COPY_REQUIRES_IDENTICAL_CLASSES);
  CopyPlainProperties(Src);
end;

procedure TSqlSynNode.DeepAssign(Src: TSqlSynNode);
begin
  //Non-published internals assigned manaully.
  FNodeType := src.FNodeType;
  if ClassType <> Src.ClassType then
    raise ESQLSynException.Create(S_RTTI_COPY_REQUIRES_IDENTICAL_CLASSES);
  CopyPlainProperties(Src);
  CloneChildren(Src);
  CopyClassProperties(Src);
end;

function TSqlSynNode.GetObjectIdx(ClassPropVal: TSqlSynNode): integer;
var
  N: TSqlSynNode;
begin
  result := 0;
  N := FirstChild;
  while Assigned(N) do
  begin
    if N = ClassPropVal then
      exit;
    Inc(Result);
    N := N.NextSibling;
  end;
  raise ESQLSynException.Create(S_GET_IDX_FROM_OBJECT_NOT_FOUND);
end;

function TSqlSynNode.GetObjectFromIdx(ClassIdx: Integer): TSqlSynNode;
var
  i: integer;
begin
  i := 0;
  result := FirstChild;
  while Assigned(result) do
  begin
    if i = ClassIdx then
      exit;
    Inc(i);
    result := Result.NextSibling;
  end;
  raise ESQLSynException.Create(S_GET_OBJECT_FROM_IDX_NOT_FOUND);
end;

//N.B. We do not support *all* the various property types here, just those
//we need to get the job done. You may need to expand this if classes contain
//embedded records, dynamic arrays etc etc.
procedure TSqlSynNode.CopyProperties(Src:TSqlSynNode; CopyPlainProps: boolean; CopyClassProps: boolean);
var
  ObjTypeInfo: PTypeInfo;
  PropCount, PropIdx: integer;
  PropList: PPropList;
  PropInfo: PPropInfo;
  PropTypeInfo: PTypeInfo;

  OrdPropVal: NativeInt;
  EnumPropVal: string;
  FloatPropVal: Extended;
  StrPropVal: string;
  AnsiStrPropVal: AnsiString;
  ClassPropVal: TSqlSynNode;
  ClassIdx: integer;
  Int64PropVal: Int64;

begin
  ObjTypeInfo := PTypeInfo(ClassInfo);
  Assert(ObjTypeInfo.Kind = tkClass);
  Assert(CompareText(SymbolNameToString(ObjTypeInfo.Name), ClassName) = 0);
  //Get property list for object.
  PropCount := GetPropList(ObjTypeInfo, tkAny, nil);
  if PropCount > 0 then
  begin
    GetMem(PropList, PropCount * sizeof(pointer));
    try
      GetPropList(ObjTypeInfo, tkAny, PropList);
      //Property list now filled in with PPropInfo
      for PropIdx := 0 to Pred(PropCount) do
      begin
        //Deal with each property in turn.
        PropInfo := PropList[PropIdx];
        PropTypeInfo := PropInfo.PropType^;
        if not Assigned(PropInfo.SetProc) then
          raise ESQLSynException.Create(S_RTTI_CANNOT_COPY_READONLY_PROPERTY);
        //OK, now have just about everything we need to actually
        //stream the data.
        case PropTypeInfo.Kind of
          tkInteger: begin
            if CopyPlainProps then
            begin
              OrdPropVal := GetOrdProp(src, PropInfo);
              SetOrdProp(self, PropInfo, OrdPropVal);
            end;
          end;
          tkInt64: begin
            if CopyPlainProps then
            begin
              Int64PropVal := GetInt64Prop(src, PropInfo);
              SetInt64Prop(self, PropInfo, Int64PropVal);
            end;
          end;
          tkChar: begin
            if CopyPlainProps then
            begin
              OrdPropVal := GetOrdProp(src, PropInfo);
              SetOrdProp(self, PropInfo, OrdPropVal);
            end;
          end;
          tkEnumeration : begin
            if CopyPlainProps then
            begin
              EnumPropVal := GetEnumProp(src, PropInfo);
              SetEnumProp(self, Propinfo, EnumPropVal);
            end;
          end;
          tkFloat : begin
            if CopyPlainProps then
            begin
              FloatPropVal := GetFloatProp(src, PropInfo);
              SetFloatProp(self, PropInfo, FloatPropVal);
            end;
          end;
          tkString : begin
            if CopyPlainProps then
            begin
              StrPropVal := GetStrProp(src, PropInfo);
              SetStrProp(self, PropInfo, StrPropVal);
            end;
          end;
          tkSet : begin
            if CopyPlainProps then
            begin
              StrPropVal := GetSetProp(src, PropInfo);
              SetSetProp(self, PropInfo, StrPropVal);
            end;
          end;
          tkClass : begin
            if CopyClassProps then
            begin
              //TODO - Check Get/Set ObjectProp work as expected.
              ClassPropVal := GetObjectProp(src, PropInfo) as TSqlSynNode;
              if Assigned(ClassPropVal) then
              begin
                //Indexes in list should be same for src and dst classes.
                ClassIdx := src.GetObjectIdx(ClassPropVal);
                ClassPropVal := self.GetObjectFromIdx(ClassIdx);
                SetObjectProp(self, PropInfo, ClassPropVal);
              end
              else
                SetObjectProp(self, PropInfo, nil);
            end;
          end;
          tkWChar: begin
            if CopyPlainProps then
            begin
              OrdPropVal := GetOrdProp(src, PropInfo);
              SetOrdProp(self, PropInfo, OrdPropVal);
            end;
          end;
          tkLString: begin
            if CopyPlainProps then
            begin
              AnsiStrPropVal := GetAnsiStrProp(src, PropInfo);
              SetAnsiStrProp(self, Propinfo, AnsiStrPropVal);
            end;
          end;
          tkWString : begin
            if CopyPlainProps then
            begin
              StrPropVal := GetWideStrProp(src, PropInfo);
              SetWideStrProp(self, Propinfo, StrPropVal);
            end;
          end;
          tkUString: begin
            if CopyPlainProps then
            begin
              StrPropVal := GetUnicodeStrProp(src, PropInfo);
              SetUnicodeStrProp(self, PropInfo, StrPropVal);
            end;
          end;
          tkMethod,
          tkVariant,
          tkArray,
          tkRecord,
          tkInterface,
          tkDynArray,
          tkClassRef,
          tkPointer,
          tkProcedure: begin
            raise ESQLSynException.Create(S_RTTI_COPY_PROPTYPE_UNSUPP + IntToStr(Ord(ProptypeInfo.Kind)));
          end;
          tkUnknown:
            raise ESQLSynException.Create(S_RTTI_COPY_UNKNOWN_PROPTYPE);
        else
            raise ESQLSynException.Create(S_RTTI_COPY_UNDEFINED_PROPTYPE);
        end;
      end;
    finally
      FreeMem(PropList);
    end;
  end;
end;

procedure TSqlSynNode.CopyPlainProperties(Src:TSqlSynNode);
begin
  CopyProperties(Src, true, false);
end;

procedure TSqlSynNode.CopyClassProperties(Src: TSqlSynNode);
begin
  CopyProperties(Src, false, true);
end;

procedure TSqlSynNode.CloneChildren(Src: TSqlSynNode);
var
  Child, Clone: TSqlSynNode;
begin
  //Destroy all my existing children.
  Child := FirstChild;
  while Assigned(Child) do
  begin
    Child.RemoveFromTree;
    Child.Free;
    Child := FirstChild;
  end;
  //Clone src children.
  Child := src.FirstChild;
  while Assigned(Child) do
  begin
    Clone := Child.DeepClone;
    InsertTailChild(Clone);
    Child := Child.NextSibling;
  end;
end;

constructor TSQLSynNode.Create;
begin
  inherited;
  FNodeType := NodeTypeSQL;
end;

constructor TSQLSynNode.CreateWithTracker(Tracker: TTracker);
begin
  inherited;
  FNodeType := NodeTypeSQL;
end;

destructor TSQLSynNode.Destroy;
begin
  if not DLItemIsEmpty(@FSiblingListEntry) then
    DLListRemoveObj(@FSiblingListEntry);
  inherited;
end;

function TSQLSynNode.FirstChild: TSQLSynNode;
begin
  result := FContainedListHead.Flink.Owner as TSQLSynNode;
end;

function TSQLSynNode.LastChild: TSQLSynNode;
begin
  result := FContainedListHead.Blink.Owner as TSQLSynNode;
end;

function TSQLSynNode.NextSibling: TSQLSynNode;
begin
  result := FSiblingListEntry.Flink.Owner as TSQLSynNode;
end;

function TSQLSynNode.PrevSibling: TSQLSynNode;
begin
  result := FSiblingListEntry.Blink.Owner as TSQLSynNode;
end;

procedure TSQLSynNode.InsertHeadChild(Dest: TSQLSynNode);
begin
  if not (Assigned(Self) and Assigned(Dest)) then
    raise ESQLSynException.Create(S_INSERTING_NIL_CHILD);
  Assert(DLItemIsEmpty(@Dest.FSiblingListEntry));
  Assert(not Assigned(Dest.FContainerNode));
  DLListInsertHead(@self.FContainedListHead, @Dest.FSiblingListEntry);
  Dest.FContainerNode := self;
end;

procedure TSQLSynNode.InsertTailChild(Dest: TSQLSynNode);
begin
  if not (Assigned(Self) and Assigned(Dest)) then
    raise ESQLSynException.Create(S_INSERTING_NIL_CHILD);
  Assert(DLItemIsEmpty(@Dest.FSiblingListEntry));
  Assert(not Assigned(Dest.FContainerNode));
  DLListInsertTail(@self.FContainedListHead, @Dest.FSiblingListEntry);
  Dest.FContainerNode := self;
end;

procedure TSQLSynNode.InsertAfterSibling(Dest: TSQLSynNode);
begin
  if not (Assigned(Self) and Assigned(Dest)) then
    raise ESQLSynException.Create(S_INSERTING_NIL_CHILD);
  Assert(DLItemIsEmpty(@Dest.FSiblingListEntry));
  Assert(not Assigned(Dest.FContainerNode));
  DLItemInsertAfter(@self.FSiblingListEntry, @dest.FSiblingListEntry);
  Dest.FContainerNode := self.FContainerNode;
end;

procedure TSQLSynNode.InsertBeforeSibling(Dest: TSQLSynNode);
begin
  if not (Assigned(Self) and Assigned(Dest)) then
    raise ESQLSynException.Create(S_INSERTING_NIL_CHILD);
  Assert(DLItemIsEmpty(@Dest.FSiblingListEntry));
  Assert(not Assigned(Dest.FContainerNode));
  DLItemInsertBefore(@self.FSiblingListEntry, @dest.FSiblingListEntry);
  Dest.FContainerNode := self.FContainerNode;
end;

procedure TSQLSynNode.RemoveFromTree;
begin
  Assert(DLItemIsEmpty(@FSiblingListEntry) = not Assigned(FContainerNode));
  if Assigned(FContainerNode) then
  begin
    FContainerNode := nil;
    DLListRemoveObj(@FSiblingListEntry);
  end;
end;

procedure TSQLSynNode.ValidateAST;
var
  N: TSQLSynNode;
begin
  ValidateSelf;
  N := FirstChild;
  while Assigned(N) do
  begin
    N.ValidateAST;
    N := N.NextSibling;
  end;
end;

procedure TSQLSynNode.ValidateSelf;
begin
  if Assigned(FContainerNode) = (self is TSqlSynTopLevel) then
    raise ESQLSynException.CreateCtxt(S_NO_PARENT + ClassName, self, nil);
end;

function TSQLSynNode.AsText: string;
var
  PropCount, PropIdx: integer;
  PropList: PPropList;
  PropInfo: PPropInfo;
  PropName, S: string;
  I64: Int64;
begin
  result := ClassName;
  if SameText(Copy(result, 1, 7), 'TSqlSyn') then
    result := Copy(result, 8, MaxInt)
  else if SameText(Copy(result, 1, 4), 'TSql') then
    result := Copy(result, 5, MaxInt)
  else if Copy(result, 1, 1) = 'T' then
    result := Copy(result, 2, MaxInt);
  PropCount := GetPropList(PTypeInfo(ClassInfo), tkAny, nil);
  GetMem(PropList, PropCount * SizeOf(Pointer));
  try
    GetPropList(PTypeInfo(ClassInfo), tkAny, PropList);
    for PropIdx := 0 to Pred(PropCount) do
    begin
      PropInfo := PropList[PropIdx];
      PropName := SymbolNameToString(PropInfo.Name);
      S := '';
      case PropInfo.PropType^.Kind of
        tkEnumeration:
          if PropInfo.PropType^ = TypeInfo(Boolean) then
          begin
            if GetOrdProp(Self, PropInfo) <> 0 then
              S := PropName;
          end
          else
            S := PropName + '=' + GetEnumProp(Self, PropInfo);
        tkInteger, tkChar, tkWChar:
          if GetOrdProp(Self, PropInfo) <> 0 then
            S := PropName + '=' + IntToStr(GetOrdProp(Self, PropInfo));
        tkInt64:
        begin
          I64 := GetInt64Prop(Self, PropInfo);
          if I64 <> 0 then
            S := PropName + '=' + IntToStr(I64);
        end;
        tkString, tkLString, tkWString, tkUString:
        begin
          S := GetStrProp(Self, PropInfo);
          if S <> '' then
            S := PropName + '=''' + S + '''';
        end;
      end;
      if S <> '' then
        result := result + ' ' + S;
    end;
  finally
    FreeMem(PropList);
  end;
end;

function TSQLSynNode.TreeAsText: string;
begin
  result := ChildrenSql(Self, ' ');
end;

procedure TSqlSynNode.OptionalExecError(ErrType: TMemDBSQLErrorOption);
begin
  if ErrType in Top.FTMAPI.CompatOptions.SQLErrorOptions then
    raise ESqlSynNotSupportedException.CreateCtxt(
      MemDb2Misc.OptionalSqlErrorString(ErrType), self, nil)
  else
    LogExecOutput('Warning: ' + MemDb2Misc.OptionalSqlErrorString(ErrType));
end;

procedure TSqlSynNode.LogExecOutput(Msg: string);
  var
  Tmp: UTF8String;
  BLen: integer;
begin
  Msg := Msg + #13 + #10;
  Tmp := UTF8Encode(Msg);
  BLen := Length(Tmp);
  Top.LogStream.WriteBuffer(Tmp[1], BLen);
end;

function TSqlSynNode.GetSymTab: TSqlSymTab;
begin
  result := nil;
end;

procedure TSqlSynNode.SetSymTab(Tab: TSqlSymTab);
begin
  raise ESqlSynInternalException.CreateCtxt(S_NO_SYMTAB_FOR_THIS_NODE, self, nil);
end;

function TsqlSynNode.GetEnclosingSymTab: TSqlSymTab;
var
  N: TSqlSynNode;
begin
  if not Assigned(FContainerNode) then
    raise ESqlSynInternalException.Create(S_TOP_LEVEL_NO_ENCLOSING_SYMTAB);
  N := FContainerNode as TSqlSynNode;
  while Assigned(N) and not Assigned(N.SymTab) do
    N := N.FContainerNode as TSqlSynNode;
  //Every search up should terminate in a node with a symbol table.
  if not Assigned(N) then
    raise ESqlSynInternalException.Create(S_SYMTAB_FIND_UNDERFLOW);
  result := N.SymTab;
end;

function TSqlSynNode.ApplySchemaNaming(Name: string): string;
begin
  result := Name;
  //TODO.
end;


{ TSqlSynList }

procedure TSqlSynList.MergeEvalResult(Ctxt: TSqlEvalContext; var Res: TSqlVal; CRes: TSqlVal);
begin
  if Assigned(CRes) then
    raise ESQLSynException.CreateCtxt(S_NO_RESULT_MERGE_DEFINED + ClassName, self, nil);
end;

//TODO - Remains to be seen whether we want lists to eval generically.
//Might not be needed depending on the list parent.
function TSqlSynList.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  C: TSqlSynNode;
  R: TSqlVal;
begin
  C := FirstChild;
  result := nil;
  while Assigned(C) do
  begin
    R := C.Eval(Ctxt);
    MergeEvalResult(Ctxt, result, R);
    C := C.NextSibling;
  end;
end;

function TSqlSynList.TreeAsText: string;
begin
  result := ChildrenSql(Self, ', ');
end;

{ TSQLSynExpr }

function TSQLSynExpr.ExprText: string;
begin
  result := ChildrenSql(Self, ' ');
end;

function TSQLSynExpr.TreeAsText: string;
var
  i: integer;
begin
  result := ExprText;
  for i := 1 to ParenCount do
    result := '(' + result + ')';
end;

{ TSqlSynIdentWrapper }

function TSqlSynIdentWrapper.ExprText: string;
begin
  result := NodeSql(Ident);
end;


function TSqlSynIdentWrapper.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  C: TSqlSynNode;
  CE: TSqlSynExpr;
  InsTab: TSqlSymTab;
begin
  if NullOrDefaultEval(Ctxt) then
    raise ESqlSynInternalException.CreateCtxt(S_IDENT_WRAPPER_UNKNOWN_MODE, self, nil);
  case Ctxt.EvalMode of
    sevResolveCatalogObjects: begin
      result := Ident.Eval(Ctxt);
      C := FContainerNode as TSqlSynNode;
      if C.FSNodeType = sntExpr then
      begin
        CE := C as TSqlSynExpr;
        if CE.ExprType = TSqlSynExprType.setCorrelation then
          exit; //Wrapped in a correlation which will provide the name.
      end;
      //No correlation, need to give the used name to the local
      //symtab of the query expression.
      InsTab := Ctxt.StmtLocalSymTab;
      if not Assigned(InsTab) then
        raise ESqlSynInternalException.CreateCtxt(S_IDENT_WRAPPER_NO_SYMTAB, self, nil);
      if InsTab <> GetEnclosingSymTab then
        raise ESqlSynInternalException.CreateCtxt(S_IDENT_WRAPPER_BAD_SYMTAB, self, nil);

      //Context gives us symtab entry which resolved the name.
      //Just use that, don't pollute local symtab with schema names.
      Assert(Assigned(Ctxt.ResolvedSymEnt));
      InsTab.Insert(Ctxt.ResolvedSymEnt.Name, sttTable, nil, self, result);
      Ctxt.ResolvedSymEnt := nil;
    end;
    sevSelectListDetermineColumns: begin
      //Pass down transparently to ident.
      result := Ident.Eval(Ctxt);
    end;
  else
    raise ESqlSynInternalException.CreateCtxt(S_IDENT_WRAPPER_UNKNOWN_MODE, self, nil);
  end;
end;

{ TSQLSynLiteral }

function TSQLSynLiteral.ExprText: string;
begin
  case LitType of
    sltNatString: result := 'N' + QuoteSql(Text, '''');
    sltString, sltIntervalString: result := QuoteSql(Text, '''');
    sltBitString: result := 'B' + QuoteSql(Text, '''');
    sltHexString: result := 'X' + QuoteSql(Text, '''');
    sltDate: result := 'DATE ' + QuoteSql(Text, '''');
    sltTime: result := 'TIME ' + QuoteSql(Text, '''');
    sltTimestamp: result := 'TIMESTAMP ' + QuoteSql(Text, '''');
  else
    //Numbers: Text is the number as written.
    result := Text;
  end;
end;

{ TSQLSynIntervalLiteral }

function TSQLSynIntervalLiteral.ExprText: string;
begin
  result := 'INTERVAL ';
  if Negated then
    result := result + '-';
  result := result + NodeSql(Interval) + OptSql(' ', Qualifier);
end;

{ TSQLSynIdent }

function TSQLSynIdent.TreeAsText: string;
begin
  //SqlText is the name as written (delimited parts keep their quotes).
  if SqlText <> '' then
    result := SqlText
  else
    result := IdentName;
  if LocalName then
    result := 'MODULE.' + result;
end;

function TSqlSynIdent.Eval(Ctxt: TSqlEvalContext): TSqlVal;

  procedure ResolveCatalogObjects;
  var
    ST: TSqlSymTab;
    Ent: TSqlSymEntry;
    TmpName: string;
  begin
    if TSqlSymTab.NameIsQualified(IdentName) then
    begin
      ST := Top.GetSymTab;
      //Qualified catalog lookup.
      Ent := ST.LookupQualified(IdentName);
    end
    else
    begin
      //TODO - Not convinced this is quite right, but it should be
      //close enough.
      ST := GetEnclosingSymTab;
      Ent := ST.AscendingLookup(IdentName);
      if not Assigned(Ent) then
      begin
        TmpName := Top.ApplySchemaNaming(IdentName);
        ST := Top.GetSymTab;
        //Qualified catalog lookup.
        Ent := ST.LookupQualified(TmpName);
      end;
    end;
    if not Assigned(Ent) then
      raise ESQLSynException.CreateCtxt(S_UNRESOLVED_IDENT + IdentName, self, nil);

    if (Ent.EntryType = sttTable) then
    begin
      TmpName := (Ent.ContainerTab as TSqlSymTab).EntryToQualified(Ent);

      result := TSqlVal.MakeFromRelation(
        TSqlRelation.TableIdentToRelation(Top.GetActiveTransaction, TmpName));
    end
    else if (Ent.EntryType = sttValCorrelation) then
    begin
      result := Ent.Val.AddRef as TSqlVal;
    end
    else
      raise ESqlSynException.CreateCtxt(S_IDENT_WRONG_TYPE + IdentName
        + ' ' + Sql92Data.EntryTypeStr[Ent.EntryType], self, nil);
    Ctxt.ResolvedSymEnt := Ent;
  end;

  procedure SelectlistDetermineColumns;
  var
    Ent: TSqlSymEntry;
    ResRel, RelIn: TSqlRelationInternals;
    InColDef, OutColDef: TSqlRelationColDef;
    InColIdx, OutColIdx, ContIdx: integer;
  begin
    //I am a directly wrapped identifier in a column specification.
    if (not Assigned(Ctxt.StmtLocalSymTab)) or
      (Ctxt.StmtLocalSymTab <> GetEnclosingSymTab) then
      raise ESqlSynInternalException.CreateCtxt(S_IDENT_BAD_COL_SYMTAB, self, nil);
    Assert(not self.Wildcard);
    //Lookup column, possibly qualified, not ascending.
    Ent := Ctxt.StmtLocalSymTab.LookupQualified(IdentName);
    if not (Assigned(Ent) and (Ent.EntryType = sttColRef)) then
      raise ESQLSynException.CreateCtxt(S_IDENT_BAD_COLREF, self, nil);
    //Unqualified name is Ent.Name
    //Ent.Val is the table with the input col def, but we don't know
    //which one it is.

    //Check resolves correctly to evaluated tables.
    if not InValList(Ctxt.StmtInputs, Ent.Val) then
      raise ESqlSynInternalException.Create(S_IDENT_COLREF_INTERNAL);
    //Check column name resolves in source relation.
    RelIn := TSqlRelationInternals(TSqlVal.VToR(Ent.Val));
    if not RelIn.ColumnByName(Ent.Name, InColIdx) then
      raise ESqlSynInternalException.CreateCtxt(S_IDENT_COLREF_INTERNAL, self, nil);

    InColDef := RelIn.Columns[InColIdx];
    ResRel := TSqlRelationInternals(TSqlVal.VToR(Ctxt.StmtResult));
    OutColIdx := Length(ResRel.FColDefs);

    if not InValListI(ResRel.FContainedRelations, Ent.Val, ContIdx) then
    begin
      ContIdx := Length(ResRel.FContainedRelations);
      SetLength(ResRel.FContainedRelations, Succ(ContIdx));
      ResRel.FContainedRelations[ContIdx] := Ent.Val.AddRef as TSqlVal;
    end;

    Assert(InColDef.Name = Ent.Name);
    OutColDef.Name := InColDef.Name; //Might be overwritten later by _AS
    OutColDef.BaseFieldName := '';
    OutColDef.Resolve := srrContainedCol;
    OutColDef.ContainedRelationOffset := ContIdx;
    OutColDef.ContainedColOffset := InColIdx;
    SetLength(ResRel.FColDefs, Succ(OutColIdx));
    ResRel.FColDefs[OutColIdx] := OutColDef;
    result := nil;
  end;

begin
  //Need ident to execute in some mode whereby we know the scope/type
  //of names being resolved.
  if NullOrDefaultEval(Ctxt) then
    raise ESqlSynInternalException.Create(S_IDENT_UNKNOWN_MODE);
  case Ctxt.EvalMode of
    sevResolveCatalogObjects: begin
      ResolveCatalogObjects;
    end;
    sevSelectListDetermineColumns: begin
      SelectListDetermineColumns;
    end;
  else
    raise ESqlSynInternalException.Create(S_IDENT_UNKNOWN_MODE);
  end;
end;

{ TSQLSynType }

function TSQLSynType.TreeAsText: string;
begin
  //Lengths and precisions are ignored by the grammar, so not kept.
  case GeneralType of
    sgtExactNumeric: result := 'NUMERIC';
    sgtApproxNumeric: result := 'FLOAT';
    sgtNatString: result := 'NATIONAL CHARACTER VARYING';
    sgtString: result := 'CHARACTER VARYING';
    sgtBitString, sgtHexString: result := 'BIT VARYING';
    sgtDate: result := 'DATE';
    sgtTime: result := 'TIME';
    sgtTimestamp: result := 'TIMESTAMP';
    sgtInterval: result := 'INTERVAL';
  else
    result := '';
  end;
end;

{ TSQLSynIntervalType }

function TSQLSynIntervalType.TreeAsText: string;
begin
  result := 'INTERVAL' + OptSql(' ', Qualifier);
end;

{ TSqlSynBuiltin }

function TSqlSynBuiltin.ExprText: string;
begin
  case BuiltInType of
    sftCurrentDate: result := 'CURRENT_DATE';
    sftCurrentTime: result := 'CURRENT_TIME';
    sftCurrentTimestamp: result := 'CURRENT_TIMESTAMP';
    sftUser: result := 'USER';
    sftCurrentUser: result := 'CURRENT_USER';
    sftSessionUser: result := 'SESSION_USER';
    sftSystemUser: result := 'SYSTEM_USER';
    sftNull: result := 'NULL';
    sftValue: result := 'VALUE';
  else
    result := '';
  end;
end;

{ TSQLSynIntervalQualifier }

function TSQLSynIntervalQualifier.TreeAsText: string;
begin
  result := QualFieldSql(Start);
  if _End <> Start then
    result := result + ' TO ' + QualFieldSql(_End);
end;

{ TSqlSynTopLevel }

function TSqlSynTopLevel.GetSymTab: TSqlSymTab;
begin
  result := FSymTab;
end;

procedure TSqlSynTopLevel.SetSymTab(Tab: TSqlSymTab);
begin
  if Assigned(FSymTab) = Assigned(Tab) then
    raise ESqlSynInternalException.CreateCtxt(S_SYMTAB_OVERWRITE_OR_DUP_CLEAR, self, nil);
  FSymTab := Tab;
end;

procedure TSqlSynTopLevel.ManualStartTxion(Read: boolean; Exclusive: boolean; Iso: TMDBIsolationLevel);
begin
  if Assigned(FTransaction) or Assigned(FAutoTransaction) then
    raise ESQLSynException.CreateCtxt(S_TRANSACTION_ALREADY, self, nil);
  FTransaction := StartTxionInternal(Read, Exclusive, Iso);
end;

function TSqlSynTopLevel.StartTxionInternal(Read: boolean; Exclusive: boolean; Iso: TMDBIsolationLevel): TMemDBTransaction;
var
  Mode: TMDBAccessMode;
  Sync: TMDBSyncMode;
begin
  Sync := amLazyWrite;
  if FAutoRWRead then
  begin
    if FAutoExclusive then
      Mode := amReadShared
    else
      Mode := amReadRWShare;
  end
  else
  begin
    if FAutoExclusive then
      Mode := amWriteExclusive
    else
      Mode := amWriteRWShare;
  end;
  result := (FTMAPI.AssociatedSession as TMemDBSession)
    .StartTransaction(Mode, Sync, Iso);
  PostTxionStart(result);
end;


procedure TSqlSynTopLevel.AutoStartTxion;
begin
  if not (Assigned(FTransaction) or Assigned(FAutoTransaction)) then
    FAutoTransaction := StartTxionInternal(FAutoRWRead, FAutoExclusive, FIso);
end;

procedure TSqlSynTopLevel.ManualCommitTxion;
var
  Tr: TMemDbTransaction;
begin
  if Assigned(FAutoTransaction) or Assigned(FTransaction) then
  begin
    Assert(not (Assigned(FAutoTransaction) and Assigned(FTransaction)));
    if Assigned(FAutoTransaction) then
      Tr := FAutoTransaction
    else
      Tr := FTransaction;
    try
      Tr.CommitAndFree;
      FAutoTransaction := nil;
      FTransaction := nil;
    except
      Tr.RollbackAndFree;
      FAutoTransaction := nil;
      FTransaction := nil;
      raise;
    end;
  end;
end;

procedure TSqlSynTopLevel.ManualRollbackTxion;
var
  Tr: TMemDbTransaction;
begin
  if Assigned(FAutoTransaction) or Assigned(FTransaction) then
  begin
    Assert(not (Assigned(FAutoTransaction) and Assigned(FTransaction)));
    if Assigned(FAutoTransaction) then
      Tr := FAutoTransaction
    else
      Tr := FTransaction;
    Tr.RollbackAndFree;
    FAutoTransaction := nil;
    FTransaction := nil;
  end;
end;

procedure TSqlSynTopLevel.AutoCommitTxion;
begin
  if Assigned(FAutoTransaction) then
  begin
    try
      FAutoTransaction.CommitAndFree;
      FAutoTransaction := nil;
    except
      FAutoTransaction.RollbackAndFree;
      FAutoTransaction := nil;
      raise;
    end;
  end;
end;

procedure TSqlSynTopLevel.PostTxionStart(Txion: TMemDBTransaction);

var
  TblStrings: TStringList; //TODO - More later, for the moment just tables.

  procedure TrimExisting(SymTab: TSqlSymTab);
  var
    C: integer;
    Ent: TSqlSymEntry;
    EntTab: TSqlSymTab;
    QualName: string;
  begin
    C := 0;
    while C < SymTab.Count do
    begin
      Ent := SymTab.ByIndex(C);
      if Assigned(Ent.Tab) then
      begin
        EntTab := (Ent.Tab) as TSqlSymTab;
        TrimExisting(EntTab);
        if (EntTab.Count = 0) and not Assigned (EntTab.OwnerNode)then
          SymTab.Delete(Ent.Name);
        //TODO - Assert Ent.EntryType?
      end
      else
      begin
        //TODO - handle things other than tables.
        if Ent.EntryType = sttTable then
        begin
          QualName := SymTab.EntryToQualified(Ent);
          if TblStrings.IndexOf(QualName) < 0 then
            SymTab.Delete(Ent.Name);
        end;
      end;
    end;
  end;

  procedure AddNewPart(SymTab: TSqlSymTab; Name: string);
  var
    DPos: integer;
    Ent: TSqlSymEntry;
    NPart, NNext: string;
    ChildTab: TSqlSymTab;
  begin
      DPos := Pos('.', Name);
      if DPos > 0 then
      begin
        NPart := Copy(Name, 1, Pred(DPos));
        NNext := Copy(Name, Succ(DPos), Length(Name));
        ChildTab := nil;
        Ent := SymTab.Lookup(NPart);
        if Assigned(Ent) then
        begin
          if Ent.EntryType <> TSqlSymEntryType.sttSchema then
            raise ESQLSynException.Create(S_SYMTAB_DUP_NAME + Name + ' ' +
                                    EntryTypeStr[sttSchema] +
                                    S_SYMTAB_CONFLICTS_WITH +
                                    EntryTypeStr[Ent.EntryType]);
          //Else OK, use child SymTab.
          ChildTab := Ent.Tab as TSqlSymTab;
          Assert(Assigned(ChildTab));
        end;
        if not Assigned(ChildTab) then
        begin
          ChildTab := TSqlSymTab.Create;
          try
            ChildTab.OwnerNode := nil;
            ChildTab.SymTabName := NPart;
            ChildTab.SymTabType := stttSchema;
            ChildTab.ParentTab := SymTab;
            ChildTab.OwnerNode := self;
            //Do not register child tab as the symtab of top level.
            SymTab.Insert(NPart, sttSchema, ChildTab, nil, nil);
          finally
            ChildTab.Release; //Insert Add-refs, so this will free if not inserted.
          end;
        end;
        AddNewPart(ChildTab, NNext);
      end
      else
      begin
        Ent := SymTab.Lookup(Name);
        if Assigned(Ent) then
        begin
          if Ent.EntryType <> TSqlSymEntryType.sttTable then
            raise ESQLSynException.Create(S_SYMTAB_DUP_NAME + Name + ' ' +
                                    EntryTypeStr[sttTable] +
                                    S_SYMTAB_CONFLICTS_WITH +
                                    EntryTypeStr[Ent.EntryType]);
          //Else, OK, already in catalog.
        end
        else
        begin
          //Need new entry for table.
          SymTab.Insert(Name, TSqlSymEntrytype.sttTable, nil, nil, nil);
        end;
      end;
  end;

  procedure AddNew(SymTab: TSqlSymTab);
  var
    C: integer;
  begin
    for C := 0 to Pred(TblStrings.Count) do
      AddNewPart(SymTab, TblStrings[C]);
  end;

var
  API: TMemAPIDatabase;
  TblAPI: TMemAPITable;
  i: integer;

begin
  API := Txion.GetAPI;
  try
    TblStrings := API.GetEntityNames;
    try
      i := 0;
      while i < TblStrings.Count do
      begin
        TblAPI := API.GetAPIObjectFromEntity(TblStrings[i], APITableMetadata) as TMemAPITable;
        if Assigned(TblAPI) then
        begin
          Inc(i);
          TblAPI.Free;
        end
        else
          TblStrings.Delete(i);
      end;
      TrimExisting(SymTab);
      AddNew(SymTab);
    finally
      TblStrings.Free;
    end;
  finally
    API.Free;
  end;
end;

procedure TSqlSynTopLevel.AutoTxionStatement(Node: TSqlSynNode;
  out NeedsTxion: boolean;
  out CanAutoCommit: boolean);
begin
  Assert(Assigned(Node));
  case Node.SNodeType of
    sntExpr: begin
      if (Node as TSqlSYnExpr).ExprType = setDirectQueryWrapper then
      begin
        NeedsTxion := true;
        CanAutoCommit := true;
      end
      else
        raise ESqlSynInternalException.Create(S_UNABLE_DETERMINE_TXION_BEHAVIOUR);
    end;
    sntStructural: begin
      case (Node as TSqlSynStructural).StructuralType of
        sstDmlNoCursor: begin
          NeedsTxion := true;
          CanAutoCommit := true;
        end;
        sstCreateorDecl, sstDrop,sstAlter: begin
          case (Node as TSQLSynCreateOrDecl).CreateOrDeclType of
            codTable, codView: begin
              NeedsTxion := true;
              CanAutoCommit := true;
            end;
            //Cursors not declared in interactive SQL (Modules only).
            codSchema: begin
              //Schema defns can define tables/ views.
              NeedsTxion := true;
              CanAutoCommit := true;
            end;
            codDomain, codAssertion: begin
              //TODO Currently domains / assertions have no persistent state.
              NeedsTxion := false;
              CanAutoCommit := false;
            end;
          else
            raise ESqlSynInternalException.Create(S_UNABLE_DETERMINE_TXION_BEHAVIOUR);
          end;
        end;
        sstMiscStatement: begin
          case (Node as TSqlSynMiscStatement).MiscStatementType of
            smstGrant, smstRevoke: begin
              //No persistent state for permissions at the moment.
              NeedsTxion := false;
              CanAutoCommit := false;
            end;
            smstStartTransaction, smstSetTransaction,
            smstCommit, smstRollback: begin
              //Explicitly no auto txion handling for c/r.
              NeedsTxion := false;
              CanAutoCommit := false;
            end;
            smstSetConstraintsMode: begin
              //TODO And we'll shrug our shoulders on contraints mode for the moment.
              NeedsTxion := false;
              CanAutoCommit := false;
            end;
            smstConnect, smstSetConnection,
            smstDisconnect, smstSessionSet: begin
              //Session statements are explicitly ignored, we handle sessions in pascal.
              NeedsTxion := false;
              CanAutoCommit := false;
            end
          else
            raise ESqlSynInternalException.Create(S_UNABLE_DETERMINE_TXION_BEHAVIOUR);
          end;
        end;
      else
        raise ESqlSynInternalException.Create(S_UNABLE_DETERMINE_TXION_BEHAVIOUR);
      end;
    end;
  else
    raise ESqlSynInternalException.Create(S_UNABLE_DETERMINE_TXION_BEHAVIOUR);
  end;
end;

function TSqlSynTopLevel.GetActiveTransaction: TMemDBTransaction;
begin
  Assert((not Assigned(FTransaction)) or (not Assigned(FAutoTransaction)));
  if Assigned(FTransaction) then
    result := FTransaction
  else if Assigned(FAutoTransaction) then
    result := FAutoTransaction
  else
    result := nil;
end;

constructor TSqlSynTopLevel.Create;
begin
  inherited;
  FIso := ilReadRepeatable;
  FSymTab := TSqlSymTab.Create;
  FSymTab.OwnerNode := self;
end;

constructor TSqlSynTopLevel.CreateWithTracker(Tracker: TTracker);
begin
  inherited;
  FIso := ilReadRepeatable;
  FSymTab := TSqlSymTab.Create;
  FSymTab.OwnerNode := self;
end;

destructor TSqlSynTopLevel.Destroy;
begin
  if Assigned(FTransaction) then
    FTransaction.RollbackAndFree;
  if Assigned(FAutoTransaction) then
    FAutoTransaction.RollbackAndFree;
  if Assigned(FSymTab) then
    FSymTab.OwnerNode := nil;
  FSymTab.Release;
  inherited;
end;

function TSqlSynTopLevel.Eval(Ctxt: TSqlEvalContext): TSqlVal;

  procedure DefaultEval;
  var
    StRet: TSqlVal;
    C, Ch: TSqlSynNode;
    NeedsTxion, CanAutoCommit: boolean;
  begin
    result := nil;
    StRet := nil;
    try
      C := FirstChild;
      case C.SNodeType of
        sntList: begin
          //TODO - Module imports.
          //TODO - Initial Symtab population.
          Assert(C is TSqlSynList);
          //Top level statements.
          Ch := C.FirstChild;
          while Assigned(Ch) do
          begin
            AutoTxionStatement(Ch, NeedsTxion, CanAutoCommit);
            if NeedsTxion then
              AutoStartTxion;
            StRet.Release;
            StRet := Ch.Eval(Ctxt);
            if CanAutoCommit then
              AutoCommitTxion;
            Ch := Ch.NextSibling;
          end;
        end;
        sntStructural: begin
          Assert(C is TSqlSynStructural);
          if (C as TSqlSYnStructural).StructuralType = sstModule then
          begin
            //TODO - Some module registration mechanism.
            //TODO - modules / schemas, wholesale copying of nodes and fixing up of tables.
          end
          else
            raise ESQLSynInternalException.CreateCtxt(S_TOP_LEVEL_UNKNOWN, self, nil);
        end;
      else
        raise ESQLSynInternalException.CreateCtxt(S_TOP_LEVEL_UNKNOWN, self, nil);
      end;
      result := StRet;
      StRet := nil;
    finally
      StRet.Release;
    end;
  end;

begin
  if NullOrDefaultEval(Ctxt) then
    DefaultEval
  else
   raise ESqlSynInternalException.CreateCtxt(S_TOP_LEVEL_UNKNOWN_MODE, self, nil);
end;

function TSqlSynTopLevel.TreeAsText: string;
var
  Child, Stmt: TSqlSynNode;
  S: string;
begin
  result := '';
  Child := FirstChild;
  if Child is TSqlSynList then
  begin
    //A script: one statement per line, each with its semicolon.
    Stmt := Child.FirstChild;
    while Assigned(Stmt) do
    begin
      S := Stmt.TreeAsText;
      if S <> '' then
        result := result + S + ';' + sLineBreak;
      Stmt := Stmt.NextSibling;
    end;
  end
  else
    result := NodeSql(Child); //A module.
end;

{ TSQLSynModule }

destructor TSqlSynModule.Destroy;
begin
  if Assigned(FSymTab) then
    FSymTab.OwnerNode := nil;
  FSymTab.Release;
  inherited;
end;

function TSqlSynModule.GetSymTab: TSqlSymTab;
begin
  result := FSymTab;
end;

procedure TSqlSynModule.SetSymTab(Tab: TSqlSymTab);
begin
  if Assigned(FSymTab) = Assigned(Tab) then
    raise ESqlSynInternalException.CreateCtxt(S_SYMTAB_OVERWRITE_OR_DUP_CLEAR, self, nil);
  FSymTab := Tab;
end;

function TSQLSynModule.TreeAsText: string;
var
  S: string;
begin
  //Header on its own line, then each declaration and procedure,
  //separated by blank lines.
  result := 'MODULE' + OptSql(' ', Name) + OptSql(' LANGUAGE ', Language)
    + OptSql(' ', AuthClause) + sLineBreak;
  S := ChildrenSql(TempTables, sLineBreak + sLineBreak);
  if S <> '' then
    result := result + sLineBreak + S + sLineBreak;
  S := ChildrenSql(Contents, sLineBreak + sLineBreak);
  if S <> '' then
    result := result + sLineBreak + S + sLineBreak;
end;

{ TSqlSynModuleAuth }

function TSqlSynModuleAuth.TreeAsText: string;
begin
  result := OptSql('SCHEMA ', Schema);
  if Assigned(Auth) then
  begin
    if result <> '' then
      result := result + ' ';
    result := result + 'AUTHORIZATION ' + Auth.TreeAsText;
  end;
end;

{ TSqlSynCreateOrDeclTable }

function TSqlSynCreateOrDeclTable.TreeAsText: string;
begin
  if Declared then
    result := 'DECLARE LOCAL TEMPORARY TABLE '
  else
  begin
    result := 'CREATE ';
    case TempOpts of
      dtoGlobalTemporary: result := result + 'GLOBAL TEMPORARY ';
      dtoLocalTemporary: result := result + 'LOCAL TEMPORARY ';
    end;
    result := result + 'TABLE ';
  end;
  result := result + NodeSql(Name) + ' (' + NodeSql(ElementList) + ')';
  case RowCommitAction of
    rcaCommitRows: result := result + ' ON COMMIT PRESERVE ROWS';
    rcaDeleteRows: result := result + ' ON COMMIT DELETE ROWS';
  end;
end;

{ TSqlSynColDef }

function TSqlSynColDef.TreeAsText: string;
var
  S: string;
begin
  result := NodeSql(Name) + OptSql(' ', Datatype) + OptSql(' DEFAULT ', _Default);
  S := ChildrenSql(Constraints, ' ');
  if S <> '' then
    result := result + ' ' + S;
end;

{ TSqlSynConstraint }

function TSqlSynConstraint.TreeAsText: string;
begin
  result := OptSql('CONSTRAINT ', Name, ' ') + NodeSql(Detail)
    + OptSql(' ', Attributes);
end;

{ TSqlSynTableConstraint }

function TSqlSynTableConstraint.TreeAsText: string;
begin
  result := OptSql('CONSTRAINT ', Name, ' ');
  if Assigned(Detail) and (Detail.DetailType = cdtReferences) then
    result := result + 'FOREIGN KEY (' + NodeSql(Columns) + ') ' + Detail.TreeAsText
  else
    result := result + NodeSql(Detail) + ' (' + NodeSql(Columns) + ')';
  result := result + OptSql(' ', Attributes);
end;

{ TSqlSynConstraintDetail }

function TSqlSynConstraintDetail.TreeAsText: string;
begin
  case DetailType of
    cdtNotNull: result := 'NOT NULL';
    cdtUnique: result := 'UNIQUE';
    cdtPrimaryKey: result := 'PRIMARY KEY';
  else
    result := '';
  end;
end;

{ TSqlSynReferencesConstraintDetail }

function TSqlSynReferencesConstraintDetail.TreeAsText: string;
begin
  result := 'REFERENCES ' + NodeSql(ReferencesTable)
    + OptSql(' (', ReferencesColumns, ')');
  case MatchType of
    mtFull: result := result + ' MATCH FULL';
    mtPartial: result := result + ' MATCH PARTIAL';
  end;
  result := result + OptSql(' ', RefAction);
end;

{ TSqlSynConstraintAttributes }

function TSqlSynConstraintAttributes.TreeAsText: string;
begin
  case Deferrable of
    ssdNotDeferrable: result := 'NOT DEFERRABLE';
    ssdDeferrable: result := 'DEFERRABLE';
  else
    result := '';
  end;
  if InitDeferred <> sidUnspec then
  begin
    if result <> '' then
      result := result + ' ';
    if InitDeferred = sidInitDeferred then
      result := result + 'INITIALLY DEFERRED'
    else
      result := result + 'INITIALLY IMMEDIATE';
  end;
end;

{ TSqlSynRefAction }

procedure TSqlSynRefAction.MergeWith(Other: TSqlSynRefAction);
begin
  if Other.UpdateAction <> rdaNone then
  begin
    Assert(UpdateAction = rdaNone);
    UpdateAction := Other.UpdateAction;
  end;
  if Other.DeleteAction <> rdaNone then
  begin
    Assert(DeleteAction = rdaNone);
    DeleteAction := Other.DeleteAction;
  end;
end;

function TSqlSynRefAction.TreeAsText: string;
begin
  //NO ACTION is the default, so it is left out.
  result := '';
  if RefDoActionSql(UpdateAction) <> '' then
    result := 'ON UPDATE ' + RefDoActionSql(UpdateAction);
  if RefDoActionSql(DeleteAction) <> '' then
  begin
    if result <> '' then
      result := result + ' ';
    result := result + 'ON DELETE ' + RefDoActionSql(DeleteAction);
  end;
end;

{ TSqlSynUnaryOperator }

function TSqlSynUnaryOperator.ExprText: string;
var
  S: string;
begin
  case ExprType of
    setUnaryNot:
      //x IS NOT TRUE is built as NOT (x IS TRUE): give it back as written.
      if (Expr is TSqlSynBinaryOperator) and (Expr.ExprType = setBinaryTest)
        and (Expr.ParenCount = 0) then
        result := NodeSql((Expr as TSqlSynBinaryOperator).Left) + ' IS NOT '
          + NodeSql((Expr as TSqlSynBinaryOperator).Right)
      else
        result := 'NOT ' + NodeSql(Expr);
    setUnaryPlus:
      result := '+' + NodeSql(Expr);
    setUnaryMinus:
    begin
      S := NodeSql(Expr);
      //Keep - - x apart: -- starts a comment.
      if Copy(S, 1, 1) = '-' then
        result := '- ' + S
      else
        result := '-' + S;
    end;
  else
    result := NodeSql(Expr);
  end;
end;

{ TSqlSynIntervalQualifierOperator }

function TSqlSynIntervalQualifierOperator.ExprText: string;
begin
  result := NodeSql(Expr) + OptSql(' ', Qualifier);
end;

{ TSqlSynCastOperator }

function TSqlSynCastOperator.ExprText: string;
begin
  result := 'CAST(' + NodeSql(Expr) + ' AS ' + NodeSql(CastType) + ')';
end;

{ TSqlSynBinaryOperator }

function TSqlSynBinaryOperator.ExprText: string;
var
  Op: string;
begin
  case ExprType of
    setBinaryOr: Op := 'OR';
    setBinaryAnd: Op := 'AND';
    setBinaryTest: Op := 'IS';
    setBinaryMul: Op := '*';
    setBinaryDiv: Op := '/';
    setBinaryAdd: Op := '+';
    setBinarySub: Op := '-';
    setBinaryCat: Op := '||';
  else
    Op := '?';
  end;
  result := NodeSql(Left) + ' ' + Op + ' ' + NodeSql(Right);
end;

{ TSqlRowValConstructor }

function TSqlRowValConstructor.ExprText: string;
begin
  //A row of several values has its brackets in ParenCount.
  result := ChildrenSql(Self, ', ');
end;

{ TSqlTableValConstructor }

function TSqlTableValConstructor.ExprText: string;
begin
  result := 'VALUES ' + ChildrenSql(Self, ', ');
end;

{ TSqlSynParameterSpec }

function TSqlSynParameterSpec.ExprText: string;
begin
  result := ':' + NodeSql(ParamName) + OptSql(' INDICATOR :', Indicator);
end;

{ TSqlSynSetFunction }

function TSqlSynSetFunction.ExprText: string;
begin
  case SetFunctionType of
    ssfAvg: result := 'AVG(';
    ssfMin: result := 'MIN(';
    ssfMax: result := 'MAX(';
    ssfSum: result := 'SUM(';
    ssfCount: result := 'COUNT(';
  else
    result := '(';
  end;
  case Quantifier of
    ssqWildCard: result := result + '*';
    ssqDistinct: result := result + 'DISTINCT ' + NodeSql(Expr);
    ssqAll: result := result + 'ALL ' + NodeSql(Expr);
  else
    result := result + NodeSql(Expr);
  end;
  result := result + ')';
end;

{ TSqlSynQueryBinary }

function TSqlSynQueryBinary.ExprText: string;
begin
  result := NodeSql(Left);
  case ExprType of
    setQueryUnion: result := result + ' UNION';
    setQueryExcept: result := result + ' EXCEPT';
    setQueryIntersect: result := result + ' INTERSECT';
  end;
  if All then
    result := result + ' ALL';
  if CorrespondingSpec then
    result := result + ' CORRESPONDING' + OptSql(' BY (', Corresponding, ')');
  result := result + ' ' + NodeSql(Right);
end;

{ TSqlSynSelectList }

function TSqlSynSelectList.TreeAsText: string;
begin
  if Wildcard then
    result := '*'
  else
    result := ChildrenSql(Self, ', ');
end;

function TSqlSynSelectList.Eval(Ctxt: TSqlEvalContext): TSqlVal;
{
  Structure under select list.
  - Wildcard, OR
    - Children of type
      - Ident, which is wildcard of table name.
      - TSqlSynDerivedColumn
        - Expr or IdentWrapper if plain ident
        - With possible correlation name.
}
  procedure EvalDetermineColumns(Ctxt: TSqlEvalContext);

    { Deal with both sorts of wildcards here,
      else deal with it in TSqlSynDerivedColumn }

    procedure AddOutputColumns(RelIn, ResRel: TSqlRelationinternals; ContainedRelOffset: integer; var OutColIdx: integer);
    var
      j: integer;
      InColDef, OutColDef: TSqlRelationColDef;
      Ent: TSqlSymEntry;
    begin
      for j := 0 to Pred(Length(RelIn.FColDefs)) do
      begin
        InColDef := RelIn.FColDefs[j];
        //Unique name? Column in SymTab.
        Ent := Ctxt.StmtLocalSymTab.Lookup(InColDef.Name);
        if Assigned(Ent) and (Ent.EntryType = sttColRef) then
          OutColDef.Name := InColDef.Name
        else
          OutColDef.Name := '';
        OutColDef.BaseFieldName := '';
        OutColDef.Resolve := TSqlRelationResolve.srrContainedCol;
        OutColDef.ContainedRelationOffset := ContainedRelOffset;
        OutColDef.ContainedColOffset := j;
        SetLength(ResRel.FColDefs, Succ(OutColIdx));
        ResRel.FColDefs[OutColIdx] := OutColDef;
        Inc(OutColIdx);
      end;
    end;

  var
    LSTab: TSqlSymTab;
    ResRel, RelIn: TSqlRelationInternals;
    i, OutColIdx: integer;
    Ent: TSqlSymEntry;
    Child: TSqlSynNode;
    ChildIdent: TSqlSynIdent;
    ChildStructural: TSQLSynStructural;
    TName: string;
  begin
    LSTab := Ctxt.StmtLocalSymTab;
    ResRel := TSqlRelationInternals(TSqlVal.VToR(Ctxt.StmtResult));
    OutColIdx := 0;
    if Wildcard then
    begin
      //Add all columns from all input tables, with a name if it's unique.
      SetLength(ResRel.FContainedRelations, Length(Ctxt.StmtInputs));
      for i := 0 to Pred(Length(ResRel.FContainedRelations)) do
      begin
        ResRel.FContainedRelations[i] := Ctxt.StmtInputs[i].AddRef as TSqlVal;
        RelIn := TSqlRelationInternals(TSqlVal.VToR(ResRel.FContainedRelations[i]));
        AddOutputColumns(RelIn, ResRel, i, OutColIdx);
      end;
    end
    else
    begin
      Child := FirstChild;
      while Assigned(Child) do
      begin
        //Do much of the processing in this node, to simplify things, rather
        //than pushing down into TSqlSynIdent etc.
        case Child.FSNodeType of
          sntIdent: begin
            //OK, Table.*, handle that here.
            ChildIdent := Child as TSqlSynIdent;
            if not ChildIdent.Wildcard then
              raise ESqlSynInternalException.CreateCtxt(S_SELECT_LIST_BAD_NODE_TYPE, self, nil);
            TName := ChildIdent.IdentName;
            if not Pos('.*', TName) = Pred(Length(TName)) then
              raise ESqlSynInternalException.CreateCtxt(S_SELECT_LIST_BAD_NODE_TYPE, self, nil);
            TName := Copy(TName, 1, Length(TName) -2);
            //Table / correlation name should be in symtab.
            Ent := Ctxt.StmtLocalSymTab.Lookup(TName);
            if not (Assigned(Ent) and (Ent.EntryType in [sttTable, sttValCorrelation])) then
              raise ESQLSynException.CreateCtxt(S_SELECT_LIST_UNKNOWN_RNAME, self, nil);

            //Cross check Ent.Val somewhere in FromvalList.
            if not InValList(Ctxt.StmtInputs, Ent.Val) then
              raise ESqlSynInternalException.CreateCtxt(S_SELECT_LIST_INTERNAL, self, nil);

            RelIn := TSqlRelationInternals(TSqlVal.VToR(Ent.Val));
            if not InValListI(ResRel.FContainedRelations, Ent.Val, i) then
            begin
              i := Length(ResRel.FContainedRelations);
              SetLength(ResRel.FContainedRelations, Succ(i));
              ResRel.FContainedRelations[i] := Ent.Val.AddRef as TSqlVal;
            end;
            OutColIdx := Length(ResRel.FColDefs);
            AddOutputColumns(RelIn, ResRel, i, OutColIdx);
          end;
          sntStructural: begin
            ChildStructural := Child as TSqlSynStructural;
            case ChildStructural.StructuralType of
              sstDerivedColumn: begin
                ChildStructural.Eval(Ctxt);
              end;
            else
              raise ESqlSynInternalException.CreateCtxt(S_SELECT_LIST_BAD_NODE_TYPE, self, nil);
            end;
          end;
        else
          raise ESqlSynInternalException.CreateCtxt(S_SELECT_LIST_BAD_NODE_TYPE, self, nil);
        end;
        Child := Child.NextSibling;
      end;
    end;
  end;

begin
  if NullOrDefaultEval(Ctxt) then
    raise ESqlSynInternalException.Create(S_SELECT_LIST_UNKNOWN_MODE);
  case Ctxt.EvalMode of
    sevSelectListDetermineColumns: begin
      EvalDetermineColumns(Ctxt);
      result := nil;
    end
  else
    raise ESqlSynInternalException.Create(S_SELECT_LIST_UNKNOWN_MODE);
  end;
end;



{ TSqlSynQuerySelect }

function TSqlSynQuerySelect.GetSymTab: TSqlSymTab;
begin
  result := FEvalLocalSymTab;
end;

procedure TSqlSynQuerySelect.SetSymTab(Tab: TSqlSymTab);
begin
  if Assigned(FEvalLocalSymTab) = Assigned(Tab) then
    raise ESqlSynInternalException.CreateCtxt(S_SYMTAB_OVERWRITE_OR_DUP_CLEAR, self, nil);
  FEvalLocalSymTab := Tab;
end;


function TSqlSynQuerySelect.SelectHeadSql: string;
begin
  result := 'SELECT ';
  case Quantifier of
    ssqDistinct: result := result + 'DISTINCT ';
    ssqAll: result := result + 'ALL ';
  end;
  result := result + NodeSql(SelectList);
end;

function TSqlSynQuerySelect.TableExprSql: string;
begin
  result := ' FROM ' + NodeSql(From) + OptSql(' WHERE ', Where)
    + OptSql(' GROUP BY ', GroupBy) + OptSql(' HAVING ', Having);
end;

function TSqlSynQuerySelect.ExprText: string;
begin
  if ImplicitJoinQuery then
    //A bare join used as a query: the parser built SELECT * FROM <join>.
    result := NodeSql(From)
  else
    result := SelectHeadSql + TableExprSql;
end;

{
    FImplicitJoinQuery: boolean;
    FQuantifier: TSqlSynSetFunctionQuantifier;
    FSelectList: TSqlSynSelectList;
    //TODO - Class types for these??
    FFrom: TSqlSynList;
    FWhere: TSqlSynExpr;
    FGroupBy: TSqlSynList;
    FHaving: TSqlSynExpr;
}

function TSqlSynQuerySelect.Eval(Ctxt: TSqlEvalContext): TSqlVal;

  function EvalFrom(ICTxt: TSqlEvalContext): TSqlValList;
  var
    Cx: TSqlSynNode;
  begin
    Cx := From.FirstChild;
    while Assigned(Cx) do
    begin
      AppendVal(result, Cx.Eval(ICtxt));
      Cx := Cx.NextSibling;
    end;
  end;

  procedure SetupColRefSymtab(ICTxt: TSqlEvalContext; const ValList: TSqlValList);

  var
    UniqueCols: TStringList;
    Val: TSqlVal;
    R: TSqlRelation;
    i, j, Ci, iTmp: integer;
    Ent: TSqlSymEntry;
    LTab: TSqlSymTab;
  begin
    UniqueCols := TStringList.Create;
    try
      UniqueCols.Sorted := true;
      for i := 0 to Pred(Length(ValList)) do
      begin
        Val := ValList[i];
        R := TSqlVal.VToR(Val);
        for j := 0 to Pred(R.ColCount) do
        begin
          if Length(R.Columns[j].Name) > 0 then
          begin
            if UniqueCols.Find(R.Columns[j].Name, Ci) then
              UniqueCols.Objects[Ci] := TObject(Integer(UniqueCols.Objects[Ci]) + 1)
            else
              Ci := UniqueCols.AddObject(R.Columns[j].Name, TObject(1));
          end;
        end;
      end;
      i := 0;
      while i < UniqueCols.Count do
      begin
        if Integer(UniqueCols.Objects[i]) > 1 then
          UniqueCols.Delete(i)
        else
          Inc(i);
      end;
      for i := 0 to Pred(Length(ValList)) do
      begin
        Val := ValList[i];
        Ent := ICtxt.StmtLocalSymTab.FindByVal(Val, iTmp);
        if not (Ent.EntryType in [sttTable, sttValCorrelation]) then
          raise ESqlSynInternalException.CreateCtxt(S_SELECT_SYMTAB_BUILD_INTERNAL, self, nil);
        R := TSqlVal.VToR(Val);
        for j := 0 to Pred(R.ColCount) do
        begin
          if Length(R.Columns[j].Name) > 0 then
          begin
            if not Assigned(Ent.Tab) then
            begin
              //Qualified (local) column names.
              LTab := TSqlSymTab.Create;
              Ent.Tab := LTab; //Transfer ownership, no AddRef
              LTab.SymTabName := Ent.Name;
              LTab.SymTabType := TSqlSymTabType.stttQueryLocal;
              LTab.ParentTab := Ent.ContainerTab as TSqlSymTab;
              LTab.OwnerNode := self;
              //Do not register child tab as "the" tab of the node.
            end
            else
              LTab := Ent.Tab as TSqlSymTab;
            //Insert local column name.
            LTab.Insert(R.Columns[j].Name, sttColRef, nil, self, Val);
            //If column name unambigous, then insert into top level tab.
            if UniqueCols.Find(R.Columns[j].Name, Ci)  then
              ICtxt.StmtLocalSymTab.Insert(R.Columns[j].Name, sttColRef, nil, self, Val);
          end;
        end;
      end;
    finally
      UniqueCols.Free;
    end;
  end;

  procedure AppendOutputPredicateTrue(ICtxt: TSqlEvalContext);
  begin
    //Assert(false);
    //TODO - Write this.
  end;

  procedure EvalWherePredicate(ICtxt: TSqlEvalContext);

    //Returns whether done.
    function InitQueryCursors(ICtxt: TSqlEvalContext): boolean;
    var
      i: integer;
    begin
      SetLength(ICtxt.QueryCursors, Length(ICtxt.StmtInputs));
      result := Length(ICtxt.QueryCursors) = 0;
      if not Result then
      begin
        Result := true;
        for i := Low(ICtxt.QueryCursors) to High(ICtxt.QueryCursors) do
        begin
          ICtxt.QueryCursors[i] := 0;
          if TSqlVal.VToR(ICtxt.StmtInputs[i]).RowCount > 0 then
            result := false;
        end;
      end;
    end;

    procedure FiniQueryCursors(ICtxt: TSqlevalContext);
    begin
      SetLength(ICtxt.QueryCursors, 0);
    end;

    function IncQueryCursors(ICtxt: TSqlEvalContext): boolean;
    var
      IncBit: integer;
      Carry: boolean;
    begin
      IncBit := 0;
      Carry := true;
      while Carry and (IncBit < Length(ICtxt.QueryCursors)) do
      begin
        Inc(ICtxt.QueryCursors[IncBit]);
        if ICtxt.QueryCursors[IncBit] >= TSqlVal.VToR(ICtxt.StmtInputs[IncBit]).RowCount then
        begin
          ICtxt.QueryCursors[IncBit] := 0;
          Inc(IncBit);
        end
        else
          Carry := false;
      end;
      result := Carry; //Carry-out at end indicates wrapped.
    end;

  var
    WhereVal: TSqlVal;
    Done: boolean;

  begin
    Done := InitQueryCursors(ICtxt);
    try
      //TODO Stupid N^M evaluation. Better ways to come later.
      //Cartesian product of inputs.
      while not Done do
      begin
        if Assigned(Where) then
        begin
          WhereVal := Where.Eval(ICtxt);
          if (not Assigned(WhereVal))
            or (WhereVal.ValType <> TSqlGeneralType.sgtTruthValue) then
            raise ESQLSynException.CreateCtxt(S_PREDICATE_NOT_TRUTHY, self, nil);
          if WhereVal.TruthVal = tvtTrue then
            AppendOutputPredicateTrue(ICtxt);
          WhereVal.Release;
        end
        else
          AppendOutputPredicateTrue(ICtxt); //No filtering always append.
        Done := IncQueryCursors(ICtxt);
      end;
    finally
      FiniQueryCursors(ICtxt);
    end;
  end;

var
  FromVals: TSqlValList;
  LocalCtxt: TSqlEvalContext;
begin
  result := nil;
  try
    if NullOrDefaultEval(Ctxt)
      or (Ctxt.EvalMode = TSqlEvalMode.sevResolveCatalogObjects) then
    begin
      SymTab := TSqlSymTab.Create;
      //This symtab assigned as "the" symtab of the node.
      SymTab.SymTabName := '';
      SymTab.SymTabType := stttQueryLocal;
      SymTab.ParentTab := GetEnclosingSymTab;
      SymTab.OwnerNode := self;
      try
        LocalCtxt := TSqlEvalContext.Create;
        try
          LocalCtxt.EvalMode := sevResolveCatalogObjects;
          LocalCtxt.StmtLocalSymTab := SymTab;

          FromVals := EvalFrom(LocalCtxt);
          //Table and Correlation names inserted as part of evaluation.

          //Setup column reference symtabs
          SetupColRefSymtab(LocalCtxt, FromVals);
          LocalCtxt.StmtInputs := FromVals;

          LocalCtxt.EvalMode := TSqlEvalMode.sevSelectListDetermineColumns;
          result := TSqlVal.MakeFromRelation(TSqlRelation.Create);
          LocalCtxt.StmtResult := result;
          //Select list create result columns.
          SelectList.Eval(LocalCtxt);

          //OK, now grind thru the source relations avaluating predicates.
          LocalCtxt.EvalMode := TSqlEvalMode.sevEvalWherePredicate;
          EvalWherePredicate(LocalCtxt);

        finally
          ClearValList(FromVals);
          LocalCtxt.Free;
        end;
      finally
        SymTab.Release;
        Assert(SymTab = nil);
      end;
    end
    else
      raise ESqlSynInternalException.Create(S_SELECT_UNKNOWN_MODE);
  except
    result.Release;
    raise;
  end;
end;


{ TSqlSynDirectQueryWrapper }

function TSqlSynDirectQueryWrapper.ExprText: string;
begin
  result := NodeSql(Query) + OptSql(' ORDER BY ', OrderBy);
end;

function TSqlSynDirectQueryWrapper.Eval(Ctxt: TSqlEvalContext): TSqlVal;
begin
  result := self.Query.Eval(Ctxt);
  if Assigned(Self.OrderBy) then
  begin
    result.Release;
    raise ESqlSynNotSupportedException.CreateCtxt(S_ORDER_BY_NOT_IMPL + self.ClassName, self, nil);
    //TODO - TSqlRelation compare/swap operations.
  end;
end;

{ TSqlSynDerivedColumn }

function TSqlSynDerivedColumn.TreeAsText: string;
begin
  result := NodeSql(Expr) + OptSql(' AS ', AsClause);
end;

function TSqlSynDerivedColumn.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  ResRel: TSqlRelationInternals;
  i, OutColIdx, OutColCalcOffset: integer;
  OutColDef: TSqlRelationColDef;
begin
  if NullOrDefaultEval(Ctxt) then
    raise ESqlSynInternalException.Create(S_DERIVED_COLUMN_UNKNOWN_MODE);
  case Ctxt.EvalMode of
    sevSelectListDetermineColumns: begin
      ResRel := TSqlRelationInternals(TSqlVal.VToR(Ctxt.StmtResult));
      case Expr.ExprType of
        setIdentWrapper: begin
          //Directly wrapped column identifier, pass it down,
          //and assume it'll add one column.
          result := Expr.Eval(Ctxt);
        end;
      else
        //Calculated column. No implicit naming.

        OutColCalcOffset := 0;
        for i := Low(ResRel.FColDefs) to High(ResRel.FColDefs) do
          if ResRel.FColDefs[i].Resolve = srrCalculated then
            Inc(OutColCalcOffset);
        //Calculated column, not direct wrapper.
        OutColDef.Name := '';
        OutColDef.BaseFieldName := '';
        OutColDef.Resolve := srrCalculated;
        OutColDef.CalcColOffset  := OutColCalcOffset;

        OutColIdx := Length(ResRel.FColDefs);
        SetLength(ResRel.FColDefs, Succ(OutColIdx));
        ResRel.FColDefs[OutColIdx] := OutColDef;

        result := nil;
      end;
      //Now we've added the column, do we have to give/change its name?
      if Assigned(AsClause) then
      begin
        i := Pred(Length(ResRel.FColDefs));
        ResRel.FColDefs[i].Name := AsClause.IdentName;
      end;
    end
  else
    raise ESqlSynInternalException.Create(S_DERIVED_COLUMN_UNKNOWN_MODE);
  end;
end;

{ TSqlSynCorrelation }

function TSqlSynCorrelation.ExprText: string;
begin
  result := NodeSql(TableLike) + OptSql(' AS ', CorrelationName)
    + OptSql(' (', Columns, ')');
end;

{
  TSqlSynCorrelation = class(TSQLSynExpr)
  private
    FTableLike: TSqlSynExpr;
    FCorrelationName: TSqlSynIdent;
    FColumns: TSqlSynList;
  public
    function ExprText: string; override;
    function Eval(Ctxt: TSqlEvalContext): TSqlVal; override;
  published
    property TableLike: TSqlSynExpr read FTableLike write FTableLike;
    property CorrelationName: TSqlSynIdent read FCorrelationName write FCorrelationName;
    property Columns: TSqlSynList read FColumns write FColumns;
  end;
}

function TSqlSynCorrelation.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  InsTab: TSqlSymTab;
  ColNode: TSqlSynNode;
  ColStrs: TStringList;
  CVal: TSqlVal;
begin
  result := nil;
  try
    //Need ident to execute in some mode whereby we know the scope/type
    //of names being added to some symtab.
    if NullOrDefaultEval(Ctxt) then
      raise ESqlSynInternalException.Create(S_CORRELATION_UNKNOWN_MODE)
    else if Ctxt.EvalMode = sevResolveCatalogObjects then
    begin
      Assert(Assigned(TableLike));
      result := TableLike.Eval(Ctxt);
      ColStrs := TStringList.Create;
      try
        if Assigned(Columns) then
        begin
          ColNode := Columns.FirstChild;
          if Assigned(ColNode) and (ColNode.SNodeType = sntIdent) then
            ColStrs.Add((ColNode as TSqlSynIdent).IdentName)
          else
            raise ESqlSynInternalException.Create(S_CORRELATION_BAD_COL);
        end;
        CVal := TSqlRelation.RenamedColumns(result, ColStrs);
        result.Release;
        Result := CVal;
      finally
        ColStrs.Free;
      end;
      if not Assigned(CorrelationName) then
        raise ESqlSynInternalException.Create(S_NO_CORRELATION_NAME);
      if (Pos('.', CorrelationName.IdentName) > 0) then
        raise ESqlSynInternalException.Create(S_BAD_CORRELATION_NAME);
      InsTab := Ctxt.StmtLocalSymTab;
      if not Assigned(InsTab) then
        raise ESqlSynInternalException.Create(S_NO_CORRELATION_SYMTAB);
      if InsTab <> GetEnclosingSymTab then
        raise ESqlSynInternalException.Create(S_BAD_CORRELATION_SYMTAB);
      InsTab.Insert(CorrelationName.IdentName, sttValCorrelation, nil, self, result);
    end
    else
      ESqlSynInternalException.Create(S_CORRELATION_UNKNOWN_MODE);
  except
    result.Release;
    raise;
  end;
end;

{ TSqlSynJoinSpec }

function TSqlSynJoinSpec.TreeAsText: string;
begin
  case SpecType of
    stJoinCond: result := 'ON ' + NodeSql(JoinCondition);
    stNamedColsJoin: result := 'USING (' + NodeSql(ColList) + ')';
  else
    result := '';
  end;
end;

{ TSqlSynJoinBinary }

function TSqlSynJoinBinary.ExprText: string;
begin
  result := NodeSql(Left) + ' ';
  if Natural then
    result := result + 'NATURAL ';
  case JoinType of
    jtLeft: result := result + 'LEFT ';
    jtRight: result := result + 'RIGHT ';
    jtFull: result := result + 'FULL ';
    jtCross: result := result + 'CROSS ';
    jtUnion: result := result + 'UNION ';
  end;
  if Outer then
    result := result + 'OUTER ';
  result := result + 'JOIN ' + NodeSql(Right) + OptSql(' ', Spec);
end;

{ TSqlSynExplicitTable }

function TSqlSynExplicitTable.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  CTxInner: TSqlEvalContext;
begin
  if SQL92Data.NullOrDefaultEval(Ctxt)
    or (Ctxt.EvalMode = TSqlEvalMode.sevResolveCatalogObjects) then
  begin
    CtxInner := TSqlEvalContext.Create;
    try
      CtxInner.EvalMode := sevResolveCatalogObjects;
      result := Self.TableName.Eval(CtxInner);
    finally
      CtxInner.Free;
    end;
  end
  else
    raise ESqlSynInternalException.Create(S_EXPLICIT_TABLE_UNKNOWN_MODE);
end;

function TSqlSynExplicitTable.ExprText: string;
begin
  result := 'TABLE ' + NodeSql(TableName);
end;

{ TSqlSynCaseAbbr }

function TSqlSynCaseAbbr.ExprText: string;
begin
  case CaseType of
    scetNullif: result := 'NULLIF(' + NodeSql(FirstExpr) + ', ' + NodeSql(LastExpr) + ')';
    scetCoalesce: result := 'COALESCE(' + NodeSql(List) + ')';
  else
    result := '';
  end;
end;

{ TSqlSynSimpleSearchedCase }

function TSqlSynSimpleSearchedCase.ExprText: string;
begin
  result := 'CASE' + OptSql(' ', Operand) + ' ' + ChildrenSql(WhenClauses, ' ')
    + OptSql(' ELSE ', _Else) + ' END';
end;

{ TSqlSynSimpleCaseWhen }

function TSqlSynSimpleCaseWhen.TreeAsText: string;
begin
  result := 'WHEN ' + NodeSql(ComparatorOrSearched) + ' THEN ' + NodeSql(_When);
end;

{ TSQLSynUnaryNumericFunction }

function TSQLSynUnaryNumericFunction.ExprText: string;
begin
  case LengthSubtype of
    lfsChar: result := 'CHAR_LENGTH(';
    lfsOctet: result := 'OCTET_LENGTH(';
    lfsBit: result := 'BIT_LENGTH(';
  else
    result := '(';
  end;
  result := result + NodeSql(Expr) + ')';
end;

{ TSqlSynExtractFunction }

function TSqlSynExtractFunction.ExprText: string;
begin
  result := 'EXTRACT(' + QualFieldSql(ExtractField) + ' FROM ' + NodeSql(Expr) + ')';
end;

{ TSqlSynBinaryNumericFunction }

function TSqlSynBinaryNumericFunction.ExprText: string;
begin
  result := 'POSITION(' + NodeSql(Expr) + ' IN ' + NodeSql(SecondExpr) + ')';
end;

{ TSqlSynCharacterFunction }

function TSqlSynCharacterFunction.ExprText: string;
begin
  case FuncType of
    cfsSubString:
      result := 'SUBSTRING(' + NodeSql(First) + ' FROM ' + NodeSql(Second)
        + OptSql(' FOR ', Third) + ')';
    cfsFold:
      if FoldType = sftUpper then
        result := 'UPPER(' + NodeSql(First) + ')'
      else
        result := 'LOWER(' + NodeSql(First) + ')';
    cfsTrim:
      //TRIM(source), or TRIM(spec char FROM source) with all three.
      if Assigned(Third) then
        result := 'TRIM(' + NodeSql(First) + ' ' + NodeSql(Second) + ' FROM '
          + NodeSql(Third) + ')'
      else
        result := 'TRIM(' + NodeSql(First) + ')';
    cfsTrimChar, cfsTrimSpec:
      result := 'TRIM(' + NodeSql(First) + ' FROM ' + NodeSql(Second) + ')';
  else
    result := '';
  end;
end;

{ TSqlSynSpecification }

function TSqlSynSpecification.ExprText: string;
begin
  case SpecType of
    sstNull: result := 'NULL';
    sstDefault: result := 'DEFAULT';
  else
    result := '';
  end;
end;

{ TSqlSynTrimSpecification }

function TSqlSynTrimSpecification.TreeAsText: string;
begin
  case SpecType of
    sttLeading: result := 'LEADING';
    sttTrailing: result := 'TRAILING';
    sttBoth: result := 'BOTH';
  else
    result := '';
  end;
end;

{ TSqlSyn1VPredicate }

function TSqlSyn1VPredicate.ExprText: string;
begin
  case PredicateType of
    sptNullPredicate: result := NodeSql(Expr) + ' IS NULL';
    sptNotNullPredicate: result := NodeSql(Expr) + ' IS NOT NULL';
    sptExistsPredicate: result := 'EXISTS ' + NodeSql(Expr);
    sptUniquePredicate: result := 'UNIQUE ' + NodeSql(Expr);
  else
    result := NodeSql(Expr);
  end;
end;

{ TSqlSynInPredicate }

function TSqlSynInPredicate.ExprText: string;
begin
  result := NodeSql(Expr);
  if PredicateType = sptNotInPredicate then
    result := result + ' NOT IN '
  else
    result := result + ' IN ';
  //A value list needs its brackets; a subquery has them in ParenCount.
  if InList is TSqlSynList then
    result := result + '(' + InList.TreeAsText + ')'
  else
    result := result + NodeSql(InList);
end;

{ TSqlSyn2VPredicate }

function TSqlSyn2VPredicate.ExprText: string;
begin
  //Only OVERLAPS uses this class directly.
  result := NodeSql(Left) + ' OVERLAPS ' + NodeSql(Right);
end;

{ TSqlSynComparisonPredicate }

function TSqlSynComparisonPredicate.ExprText: string;
begin
  result := NodeSql(Left) + ' ' + CompOpSql(CompOp) + ' ' + NodeSql(Right);
end;

{ TSqlSynQuantComparisonPredicate }

function TSqlSynQuantComparisonPredicate.ExprText: string;
begin
  result := NodeSql(Left) + ' ' + CompOpSql(CompOp) + ' ';
  case Quantifier of
    sqtAll: result := result + 'ALL ';
    sqtSome: result := result + 'SOME ';
    sqtAny: result := result + 'ANY ';
  end;
  result := result + NodeSql(Right);
end;

{ TSqlSynMatchPredicate }

function TSqlSynMatchPredicate.ExprText: string;
begin
  result := NodeSql(Left) + ' MATCH ';
  if UniqueOpt = suoUnique then
    result := result + 'UNIQUE ';
  case PartialOpt of
    spoPartial: result := result + 'PARTIAL ';
    spoFull: result := result + 'FULL ';
  end;
  result := result + NodeSql(Right);
end;

{ TSqlSyn3VPredicate }

function TSqlSyn3VPredicate.ExprText: string;
begin
  case PredicateType of
    sptBetweenPredicate, sptNotBetweenPredicate:
    begin
      result := NodeSql(Left);
      if PredicateType = sptNotBetweenPredicate then
        result := result + ' NOT';
      result := result + ' BETWEEN ' + NodeSql(Middle) + ' AND ' + NodeSql(Right);
    end;
    sptLikePredicate, sptNotLikePredicate:
    begin
      result := NodeSql(Left);
      if PredicateType = sptNotLikePredicate then
        result := result + ' NOT';
      result := result + ' LIKE ' + NodeSql(Middle) + OptSql(' ESCAPE ', Right);
    end;
  else
    result := ChildrenSql(Self, ' ');
  end;
end;

{ TSqlSynTruthValue }

function TSqlSynTruthValue.ExprText: string;
begin
  case TruthValue of
    tvtFalse: result := 'FALSE';
    tvtTrue: result := 'TRUE';
    tvtUnknown: result := 'UNKNOWN';
  else
    result := '';
  end;
end;

{ TSqlSynDeclCursor }

function TSqlSynDeclCursor.TreeAsText: string;
begin
  result := 'DECLARE ' + NodeSql(Name);
  if Insensitive then
    result := result + ' INSENSITIVE';
  if Scroll then
    result := result + ' SCROLL';
  result := result + ' CURSOR FOR ' + NodeSql(Query) + OptSql(' ORDER BY ', OrderBy)
    + OptSql(' ', Updatability);
end;

{ TSqlSynSortSpecification }

function TSqlSynSortSpecification.TreeAsText: string;
begin
  result := NodeSql(SortKey);
  case OrderingSpecType of
    ostAscending: result := result + ' ASC';
    ostDescending: result := result + ' DESC';
  end;
end;

{ TSqlSynUpdatability }

function TSqlSynUpdatability.TreeAsText: string;
begin
  if ForUpdate then
    result := 'FOR UPDATE' + OptSql(' OF ', Columns)
  else
    result := 'FOR READ ONLY';
end;

{ TSqlSynProcedure }

function TSqlSynProcedure.TreeAsText: string;
begin
  //No statement means it was not supported, so neither is the procedure.
  if not Assigned(Statement) then
    result := ''
  else
    result := 'PROCEDURE ' + NodeSql(Name) + ' (' + NodeSql(ParamDecls) + ');'
      + sLineBreak + '  ' + Statement.TreeAsText + ';';
end;

{ TSqlSynParameterDecl }

function TSqlSynParameterDecl.TreeAsText: string;
begin
  result := ':' + NodeSql(Name) + OptSql(' ', DataType);
end;

{ TSqlSynStatusParamDecl }

function TSqlSynStatusParamDecl.TreeAsText: string;
begin
  if SqlCode then
    result := 'SQLCODE'
  else if SqlState then
    result := 'SQLSTATE'
  else
    result := '';
end;

{ TSqlSynSchema }

function TSqlSynSchema.GetSymTab: TSqlSymTab;
begin
  result := FSymTab;
end;

procedure TSqlSynSchema.SetSymTab(Tab: TSqlSymTab);
begin
  if Assigned(FSymTab) = Assigned(Tab) then
    raise ESqlSynInternalException.CreateCtxt(S_SYMTAB_OVERWRITE_OR_DUP_CLEAR, self, nil);
  FSymTab := Tab;
end;

destructor TSqlSynSchema.Destroy;
begin
  if Assigned(FSymTab) then
    FSymTab.OwnerNode := nil;
  FSymTab.Release;
  inherited;
end;

function TSqlSynSchema.TreeAsText: string;
var
  S: string;
begin
  result := 'CREATE SCHEMA' + OptSql(' ', Name) + OptSql(' AUTHORIZATION ', Authorization);
  S := ChildrenSql(Elements, ' ');
  if S <> '' then
    result := result + ' ' + S;
end;

{ TSqlSynDomain }

function TSqlSynDomain.TreeAsText: string;
begin
  result := 'CREATE DOMAIN ' + NodeSql(Name) + ' AS ' + NodeSql(DataType)
    + OptSql(' DEFAULT ', _Default) + OptSql(' ', Constraint);
end;

{ TSqlSynView }

function TSqlSynView.TreeAsText: string;
begin
  result := 'CREATE VIEW ' + NodeSql(Name) + OptSql(' (', ColumnList, ')')
    + ' AS ' + NodeSql(QueryExpr);
  case ViewCheck of
    vcoCheck: result := result + ' WITH CHECK OPTION';
    vcoCascadedCheck: result := result + ' WITH CASCADED CHECK OPTION';
    vcoLocalCheck: result := result + ' WITH LOCAL CHECK OPTION';
  end;
end;

{ TSqlSynGrantStatement }

function TSqlSynGrantStatement.ObjectSql: string;
begin
  if ObjectKind <> '' then
    result := ObjectKind + ' ' + NodeSql(ObjectName)
  else
    result := NodeSql(ObjectName);
end;

function TSqlSynGrantStatement.TreeAsText: string;
begin
  result := 'GRANT ' + NodeSql(Privs) + ' ON ' + ObjectSql + ' TO '
    + NodeSql(GranteeList);
  if GrantOption then
    result := result + ' WITH GRANT OPTION';
end;

{ TSqlSynPriv }

function TSqlSynPriv.TreeAsText: string;
begin
  case Priv of
    ssptAll: result := 'ALL PRIVILEGES';
    ssptSelect: result := 'SELECT';
    ssptDelete: result := 'DELETE';
    ssptInsert: result := 'INSERT';
    ssptUpdate: result := 'UPDATE';
    ssptReferences: result := 'REFERENCES';
    ssptUsage: result := 'USAGE';
  else
    result := '';
  end;
  result := result + OptSql(' (', ColumnList, ')');
end;

{ TSqlSynAssertion }

function TSqlSynAssertion.TreeAsText: string;
begin
  result := 'CREATE ASSERTION ' + NodeSql(Name) + ' CHECK (' + NodeSql(SearchCondition)
    + ')' + OptSql(' ', Attributes);
end;

{ TSqlSynDropEntity }

function TSqlSynDropEntity.TreeAsText: string;
begin
  case DropType of
    codSchema: result := 'DROP SCHEMA ';
    codTable: result := 'DROP TABLE ';
    codView: result := 'DROP VIEW ';
    codDomain: result := 'DROP DOMAIN ';
    codAssertion: result := 'DROP ASSERTION ';
  else
    result := 'DROP ';
  end;
  result := result + NodeSql(Name);
  if DropType <> codAssertion then
    result := result + ' ' + PropagationSql(Propagation);
end;

{ TSqlSynAlterTable }

function TSqlSynAlterTable.TreeAsText: string;
begin
  result := 'ALTER TABLE ' + NodeSql(Name) + OptSql(' ', Action);
end;

{ TSqlSynAlterColDef }

procedure TSqlSynAlterColDef.PropagateNameUp;
begin
  Assert(not Assigned(ColName));
  ColName := ColDef.Name.DeepClone as TSqlSynIdent;
  InsertHeadChild(Colname);
end;

function TSqlSynAlterColDef.TreeAsText: string;
begin
  case ActionType of
    atatAddCol: result := 'ADD COLUMN ' + NodeSql(ColDef);
    atatAlterColSetDefault:
      result := 'ALTER COLUMN ' + NodeSql(ColName) + ' SET DEFAULT ' + NodeSql(DefaultClause);
    atatAlterColDropDefault:
      result := 'ALTER COLUMN ' + NodeSql(ColName) + ' DROP DEFAULT';
  else
    result := '';
  end;
end;

{ TSqlSynDropTableComponent }

function TSqlSynDropTableComponent.TreeAsText: string;
begin
  if ActionType = atatDropCons then
    result := 'DROP CONSTRAINT '
  else
    result := 'DROP COLUMN ';
  result := result + NodeSql(Name) + ' ' + PropagationSql(Propagation);
end;

{ TSqlSynAddTableConstraint }

procedure TSqlSynAddTableConstraint.PropagateNameUp;
begin
  Assert(not Assigned(Name));
  Name := Constraint.Name.DeepClone as TSqlSynIdent;
  if Assigned(Name) then
    InsertHeadChild(Name);
end;

function TSqlSynAddTableConstraint.TreeAsText: string;
begin
  result := 'ADD ' + NodeSql(Constraint);
end;

{ TSqlSynRevokeStatement }

function TSqlSynRevokeStatement.TreeAsText: string;
begin
  result := 'REVOKE ';
  if GrantOption then
    result := result + 'GRANT OPTION FOR ';
  result := result + NodeSql(Privs) + ' ON ' + ObjectSql + ' FROM '
    + NodeSql(GranteeList) + ' ' + PropagationSql(Propagation);
end;

{ TSqlSynAlterDomain }

function TSqlSynAlterDomain.TreeAsText: string;
begin
  result := 'ALTER DOMAIN ' + NodeSql(Name) + OptSql(' ', Action);
end;

{ TSqlSynAlterDomainAction }

function TSqlSynAlterDomainAction.TreeAsText: string;
begin
  if ActionType = adatAlterDropDefault then
    result := 'DROP DEFAULT'
  else
    result := '';
end;

{ TSqlSynSetDomainDefaultAction }

function TSqlSynSetDomainDefaultAction.TreeAsText: string;
begin
  result := 'SET DEFAULT ' + NodeSql(DefaultClause);
end;

{ TSqlSynAddDomainConstraintAction }

procedure TSqlSynAddDomainConstraintAction.PropagateNameUp;
begin
  Assert(not Assigned(Name));
  Name := Constraint.Name.DeepClone as TSqlSynIdent;
  if Assigned(Name) then
    InsertHeadChild(Name);
end;

function TSqlSynAddDomainConstraintAction.TreeAsText: string;
begin
  result := 'ADD ' + NodeSql(Constraint);
end;

{ TSqlSynDropDomainConstraint }

function TSqlSynDropDomainConstraint.TreeAsText: string;
begin
  result := 'DROP CONSTRAINT ' + NodeSql(Name);
end;

{ TSqlSynDmlCursor }

function TSqlSynDmlCursor.TreeAsText: string;
begin
  case DmlCursorType of
    sdcOpen: result := 'OPEN ' + NodeSql(CursorName);
    sdcClose: result := 'CLOSE ' + NodeSql(CursorName);
  else
    result := '';
  end;
end;

{ TSqlSynDmlCursorFetch }

function TSqlSynDmlCursorFetch.TreeAsText: string;
begin
  result := 'FETCH ' + OptSql('', Orientation, ' FROM ') + NodeSql(CursorName)
    + ' INTO ' + NodeSql(FetchTarget);
end;

{ TSqlSynFetchOrientation }

function TSqlSynFetchOrientation.TreeAsText: string;
begin
  case FetchOrientDir of
    sfdNext: result := 'NEXT';
    sfdPrior: result := 'PRIOR';
    sfdFirst: result := 'FIRST';
    sfdLast: result := 'LAST';
    sfdAbsolute: result := 'ABSOLUTE ' + ValueSpecSql(ValSpec);
    sfdRelative: result := 'RELATIVE ' + ValueSpecSql(ValSpec);
  else
    result := '';
  end;
end;

{ TSqlSynDmlSelectToTarget }

function TSqlSynDmlSelectToTarget.TreeAsText: string;
var
  Q: TSqlSynQuerySelect;
begin
  if SelectExpr is TSqlSynQuerySelect then
  begin
    Q := SelectExpr as TSqlSynQuerySelect;
    result := Q.SelectHeadSql + ' INTO ' + NodeSql(TargetList) + Q.TableExprSql;
  end
  else
    result := NodeSql(SelectExpr);
end;

{ TSqlSynDmlDeletePositioned }

function TSqlSynDmlDeletePositioned.TreeAsText: string;
begin
  result := 'DELETE FROM ' + NodeSql(Table) + ' WHERE CURRENT OF ' + NodeSql(CursorName);
end;

{ TSqlSynDmlDeleteSearched }

function TSqlSynDmlDeleteSearched.TreeAsText: string;
begin
  result := 'DELETE FROM ' + NodeSql(Table) + OptSql(' WHERE ', Where);
end;

{ TSqlSynDmlInsert }

function TSqlSynDmlInsert.TreeAsText: string;
begin
  result := 'INSERT INTO ' + NodeSql(Table) + ' ';
  if Assigned(Query) then
    result := result + OptSql('(', ColList, ') ') + Query.TreeAsText
  else
    result := result + 'DEFAULT VALUES';
end;

{ TSqlSynDmlCursorUpdate }

function TSqlSynDmlCursorUpdate.TreeAsText: string;
begin
  result := 'UPDATE ' + NodeSql(Table) + ' SET ' + NodeSql(SetClauseList)
    + ' WHERE CURRENT OF ' + NodeSql(CursorName);
end;

{ TSqlSynDmlSetClause }

function TSqlSynDmlSetClause.TreeAsText: string;
begin
  result := NodeSql(ColName) + ' = ' + NodeSql(UpdateSource);
end;

{ TSqlSymDmlUpdateSearched }

function TSqlSymDmlUpdateSearched.TreeAsText: string;
begin
  result := 'UPDATE ' + NodeSql(Table) + ' SET ' + NodeSql(SetClauseList)
    + OptSql(' WHERE ', WhereClause);
end;

{ Misc Transaction related functions }

procedure ParseTModes(T: TSqlSynTopLevel;
                      Node: TSqlSynNode;
                      var Read: boolean;
                      var Exclusive: boolean;
                      var Iso: TMDBIsolationLevel);
var
  M: TTransactionMode;
  C: TSqlSynNode;
begin
  Read := T.FAutoRWRead;
  Exclusive := T.FAutoExclusive;
  Iso := T.FIso;
  if Assigned(Node) then
  begin
    if Node is TSqlSYnList then
    begin
      C := Node.FirstChild;
      while Assigned(C) do
      begin
        if C is TTransactionMode then
        begin
          M := C as TTransactionMode;
          case M.ModeType of
            tmtIsolation: begin
              case M.IsoVal of
                tivReadUncommited: Iso := ilReadComitted;
                tivReadComitted: Iso := ilReadComitted;
                tivReadRepeatable: Iso := ilReadRepeatable;
                tivSnapshot: Iso := ilSnapshot;
                tivSerializable: Iso := ilSerialisable;
              else
                raise ESQLSynException.CreateCtxt(S_BAD_TRANSACTION_MODES, Node, nil);
              end;
            end;
            tmtAccessType: begin
              case M.RWVal of
                trwReadOnlyShared: begin
                  Read := true;
                  Exclusive := false;
                end;
                trwReadOnlyExclusive: begin
                  Read := true;
                  Exclusive := true;
                end;
                trwReadWriteShared: begin
                  Read := false;
                  Exclusive := false;
                end;
                trwReadWriteExclusive: begin
                  Read := false;
                  Exclusive := true;
                end;
              else
                raise ESQLSynException.CreateCtxt(S_BAD_TRANSACTION_MODES, Node, nil);
              end;
            end;
            tmtDiagnosticSize: begin
              { Nop - ignore }
            end;
          else
            raise ESQLSynException.CreateCtxt(S_BAD_TRANSACTION_MODES, Node, nil);
          end;
        end
        else
          raise ESQLSynException.CreateCtxt(S_BAD_TRANSACTION_MODES, Node, nil);
        C := C.NextSibling;
      end;
    end
    else
      raise ESQLSynException.CreateCtxt(S_BAD_TRANSACTION_MODES, Node, nil);
  end;
end;

{ TSqlSynSetTransactionStatement }

function TSqlSynSetTransactionStatement.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  Read: boolean;
  Exclusive: boolean;
  Iso: TMDBIsolationLevel;
  T: TSqlSynTopLevel;
begin
  T := Top;
  ParseTModes(T, FirstChild, Read, Exclusive, Iso);
  if Assigned(T.FTransaction) or Assigned(T.FAutoTransaction) then
    raise ESQLSynException.CreateCtxt(S_TRANSACTION_SET_ALREADY, self, nil);
  T.FAutoRWRead := Read;
  T.FAutoExclusive := Exclusive;
  T.FIso := Iso;
  result := nil;
end;

function TSqlSynSetTransactionStatement.TreeAsText: string;
begin
  result := 'SET TRANSACTION ' + NodeSql(ModeList);
end;

{ TSqlSynStartTransactionStatement }

function TSqlSynStartTransactionStatement.Eval(Ctxt: TSqlEvalContext): TSqlVal;
var
  Read: boolean;
  Exclusive: boolean;
  Iso: TMDBIsolationLevel;
  T: TSqlSynTopLevel;
begin
  T := Top;
  ParseTModes(T, FirstChild, Read, Exclusive, Iso);
  T.ManualStartTxion(Read, Exclusive, Iso);
  result := nil;
end;

function TSqlSynStartTransactionStatement.TreeAsText: string;
begin
  result := 'START TRANSACTION';
  if Assigned(ModeList) then
    result := result + ' ' + NodeSql(ModeList);
end;

{ TTransactionMode }

function TTransactionMode.TreeAsText: string;
begin
  case ModeType of
    tmtIsolation:
    begin
      result := 'ISOLATION LEVEL ';
      case IsoVal of
        tivReadUncommited: result := result + 'READ UNCOMMITTED';
        tivReadComitted: result := result + 'READ COMMITTED';
        tivReadRepeatable: result := result + 'REPEATABLE READ';
        tivSnapshot: result := result + 'SNAPSHOT';
        tivSerializable: result := result + 'SERIALIZABLE';
      end;
    end;
    tmtAccessType:
      case RWVal of
        trwReadOnlyShared: result := 'READ ONLY';
        trwReadOnlyExclusive: result := 'READ ONLY EXCLUSIVE';
        trwReadWriteShared: result := 'READ WRITE';
        trwReadWriteExclusive: result := 'READ WRITE EXCLUSIVE';
      end;
    tmtDiagnosticSize:
      result := 'DIAGNOSTICS SIZE ' + ValueSpecSql(DiagSize);
  else
    result := '';
  end;
end;

{ TSqlSynSetConstraintsModeStatement }

function TSqlSynSetConstraintsModeStatement.TreeAsText: string;
begin
  result := 'SET CONSTRAINTS ';
  if Assigned(ConstraintNameList) then
    result := result + ConstraintNameList.TreeAsText
  else
    result := result + 'ALL';
  if Immediate then
    result := result + ' IMMEDIATE'
  else
    result := result + ' DEFERRED';
end;

{ TSqlSynCommitRollbackStatement }

function TSqlSynCommitRollbackStatement.TreeAsText: string;
begin
  if Commit then
    result := 'COMMIT'
  else
    result := 'ROLLBACK';
end;

{ TSqlSynConnectStatement }

function TSqlSynConnectStatement.TreeAsText: string;
begin
  if MiscStatementType = smstSetConnection then
  begin
    if Assigned(ConnectionName) then
      result := 'SET CONNECTION ' + ValueSpecSql(ConnectionName)
    else
      result := 'SET CONNECTION DEFAULT';
  end
  else if Assigned(ServerName) then
  begin
    result := 'CONNECT TO ' + ValueSpecSql(ServerName);
    if Assigned(ConnectionName) then
      result := result + ' AS ' + ValueSpecSql(ConnectionName);
    if Assigned(UserName) then
      result := result + ' USER ' + ValueSpecSql(UserName);
  end
  else
    result := 'CONNECT TO DEFAULT';
end;

{ TSqlSynDisconnectStatement }

function TSqlSynDisconnectStatement.TreeAsText: string;
begin
  case Conns of
    ssdDefault: result := 'DISCONNECT DEFAULT';
    ssdAll: result := 'DISCONNECT ALL';
    ssdCurrent: result := 'DISCONNECT CURRENT';
    ssdSpecified: result := 'DISCONNECT ' + ValueSpecSql(ConnectionName);
  else
    result := '';
  end;
end;

{ TSqlSynSessionSetStatement }

function TSqlSynSessionSetStatement.TreeAsText: string;
begin
  case SessionSetType of
    ssstCatalog: result := 'SET CATALOG ';
    ssstSchema: result := 'SET SCHEMA ';
    ssstNames: result := 'SET NAMES ';
    ssstAuth: result := 'SET SESSION AUTHORIZATION ';
  else
    result := 'SET ';
  end;
  result := result + NodeSql(ValueSpec);
end;

end.
