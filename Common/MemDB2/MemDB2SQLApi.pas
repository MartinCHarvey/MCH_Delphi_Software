unit MemDB2SQLApi;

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

{ Unit containing top level SQL user API for MemDB.
  Raw table access available via MemDB2Api }

interface

uses
  MemDB2Buffered, MemDB2API, LockAbstractions, Classes, SQL92Data, SysUtils;

type
  TMemAPISQL = class(TMemDBGlobalAPI)
  protected
    //Some very basic concurrency protection against
    //concurrent queries, DB trying to clear down.
    FCrit: TCriticalSection;
    FRunning: boolean;
    FDeleting: boolean;
    FIdle: TEvent;

    FTree: TObject; //Actually TSqlSynNode.

    //Default impl waits.
    procedure StartRunning;
    procedure StopRunning;

    function GetInterfacedObject: TMemDBDatabase;
    property DB: TMemDBDatabase read GetInterfacedObject;
  public
    function ExecSQL(InStr: TStream; out OutStr: TStream; RetainForProcs: boolean = false): TSqlVal; overload;
    function ExecSQL(InLines: TStrings; out OutLines: TStrings; RetainForProcs: boolean = false): TSqlVal; overload;
    function ExecSQLProc({TODO - Names, types, binding}): TSqlVal;

    constructor Create;
    destructor Destroy; override;
  end;

implementation

uses MemDB2Misc, SQL92Grammar_parser, SQL92Nodes;

const
  S_QUERY_NOT_STARTED_CLEARDOWN = 'SQL query not started; DB stopping.';
{IF !DEFINED MEMDB2_TEST_APP}
  S_UNDER_CONSTRUCTION = 'SQL QUERY: Not yet fully implemented, do not use in production code.';
{ENDIF}

{ TMemAPISQL }

function TMemAPISQL.GetInterfacedObject: TMemDBDatabase;
begin
  result := FInterfacedObject.Parent as TMemDBDatabase;
end;

constructor TMemAPISql.Create;
begin
  inherited;
  FCrit := TCriticalSection.Create;
  FIdle := TEvent.Create;
  FIdle.SetEvent;
end;

destructor TMemAPISQL.Destroy;
begin
  repeat
    FCrit.Acquire;
    try
      FDeleting := true;
      if not FRunning then
        break;
    finally
      FCrit.Release;
    end;
    FIdle.WaitFor(INFINITE);
  until false;
  FCrit.Free;
  FIdle.Free;
  FTree.Free;
  inherited;
end;

procedure TMemAPISQL.StartRunning;
begin
  repeat
    FCrit.Acquire;
    try
      if FDeleting then
        raise EMemDBAPIException.Create(S_QUERY_NOT_STARTED_CLEARDOWN);
      if not FRunning then
      begin
        FRunning := true;
        FIdle.ResetEvent;
        break;
      end;
    finally
      FCrit.Release;
    end;
    FIdle.WaitFor(INFINITE);
  until false;
end;

procedure TMemAPISQL.StopRunning;
begin
  FCrit.Acquire;
  try
    FRunning := false;
    FIdle.SetEvent;
  finally
   FCrit.Release;
  end;
end;

function TMemAPISQL.ExecSQL(InLines: TStrings; out OutLines: TStrings; RetainForProcs: boolean = false): TSqlVal;
var
  InStream: TMemoryStream;
  OutStream: TStream;
begin
  InStream := TMemoryStream.Create;
  OutStream := nil;
  try
    InLines.SaveToStream(InStream);
    InStream.Seek(0, soFromBeginning);
    result := ExecSQL(InStream, OutStream);
    OutLines := TStringList.Create;
    OutStream.Seek(0, soFromBeginning);
    OutLines.LoadFromStream(OutStream);
  finally
    InStream.Free;
    OutStream.Free;
  end;
end;

function TMemAPISQL.ExecSQL(InStr: TStream; out OutStr: TStream; RetainForProcs: boolean = false): TSqlVal;
var
  Parser: Sql92GrammarParser;
  PRet: integer;
begin
{$IF !DEFINED MEMDB2_TEST_APP}
  raise EMemDBAPIException.Create(S_UNDER_CONSTRUCTION);
{$ENDIF}
  Parser := nil;
  OutStr := nil;
  Result := nil;

  StartRunning;
  try
    Parser := SQL92GrammarParser.Create;
    Parser.ErrOptionSet := FApiOpts.SQLErrorOptions;
    OutStr := TMemoryStream.Create;
    Parser.Lexer.yyinput := InStr;
    Parser.Lexer.yyoutput := OutStr;
    PRet := Parser.WrappedParse;
    if (PRet = 0) then
    begin
      FTree.Free;
      FTree := Parser.ParseResult;
      Parser.ParseResult := nil;
      try
        with FTree as TSqlSynTopLevel do
        begin
          try
            TMAPI := self;
            LogStream := OutStr;
            result := Eval(nil);
          finally
            TMAPI := nil;
            LogStream := nil;
          end;
        end;
      except
        on E: Exception do
        begin
          if Assigned(Parser) and (Assigned(Parser.Lexer)) then
          begin
            Parser.Lexer.YYOutWriteLn('*************');
            Parser.Lexer.YYOutWriteLn('Unhandled exception in SQL evaluation:' + E.Message);
            Parser.Lexer.YYOutWriteLn('*************');
            result := nil;
            //TODO - Replace SQL result val with some error val.
          end;
        end;
      end;
    end;
  finally
    if not RetainForProcs then
    begin
      FTree.Free;
      FTree := nil;
    end;
    if Assigned(Parser) and (Assigned(Parser.Lexer)) then
    begin
      Parser.Lexer.yyinput := nil;
      Parser.Lexer.yyoutput := nil;
    end;
    Parser.Free;
    StopRunning;
  end;
end;

function TMemAPISQL.ExecSQLProc({TODO - Names, types, binding}): TSqlVal;
begin
  Assert(false);
  result := nil;
end;

end.
