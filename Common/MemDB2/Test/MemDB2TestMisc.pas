unit MemDB2TestMisc;

interface

function ElapsedToTimeStr(D: double): string;

implementation

uses SysUtils;

function ElapsedToTimeStr(D: double): string;
var
  MSecsElapsed: integer;
  SecsElapsed: integer;
begin
  SecsElapsed := Trunc(D * (24.0 * 3600.0));
  D := D - (SecsElapsed / (24.0 * 3600.0));
  MSecsElapsed := Trunc(D * (24.0 * 3600.0 * 1000.0));
  if SecsElapsed < 1 then
    result := '('+ IntToStr(MSecsElapsed) + ' msecs)'
  else
    result := '('+ InttoStr(SecsElapsed) + '.' + IntToStr(MSecsElapsed) + ' secs)';
end;

end.
