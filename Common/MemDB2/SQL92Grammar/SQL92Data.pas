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
  SysUtils;

{ TODO:
  - Expression values (incl relations).
  - Variable tables
  - Type tables }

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

  TSqlEvalMode = (
    sevDefault //Whatever you'd normally expect: Statement execution, Expression evaluation.
  );
  //NIL eval context implies default execution mode.

{$IFDEF USE_TRACKABLES}
  TSqlEvalContext = class(TTrackable)
{$ELSE}
  TSqlEvalContext = class
{$ENDIF}
  end;

{$IFDEF USE_TRACKABLES}
  TSqlVal = class(TTrackedReffed)
{$ELSE}
  TSqlVal = class(TReffed)
{$ENDIF}
  end;

implementation

uses
  Sql92Nodes;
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

{ TSqlEvalContext }

{ TSqlVal }

end.
