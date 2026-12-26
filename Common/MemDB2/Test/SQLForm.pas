unit SQLForm;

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

interface

uses
  System.SysUtils, System.Types, System.UITypes, System.Rtti, System.Classes,
  System.Variants, FMX.Types, FMX.Controls, FMX.Forms, FMX.Dialogs,
  FMX.StdCtrls, FMX.Layouts, FMX.Memo, MemDB2, MemDB2Api, MemDB2Misc,
  MemDB2Buffered, FMX.Memo.Types, FMX.Controls.Presentation, FMX.ScrollBox;

type
  //Outcome expected from a test transaction.
  // txOK         - body and commit both succeed.
  // txFailAPI    - an API call in the body is refused (EMemDBAPIException),
  //                after the body has called Arm.
  // txFailCommit - the body succeeds, but commit fails a constraint
  //                (EMemDBConsistencyException).
  TTxExpect = (txOK, txFailAPI, txFailCommit);
  TTxBody = reference to procedure(DB: TMemAPIDatabase);

  TSQLFrm = class(TForm)
    ResMemo: TMemo;
    DbgLabel: TLabel;
    Button1: TButton;
    SQLNullCompat: TButton;
    SQLMemo: TMemo;
    ExecSqlBtn: TButton;
    ClearLogBtn: TButton;
    ClearSQLBtn: TButton;
    LoadBtn: TButton;
    SelectTest: TButton;
    procedure FormCreate(Sender: TObject);
    procedure FormShow(Sender: TObject);
    procedure FormHide(Sender: TObject);
    procedure SQLNullCompatClick(Sender: TObject);
    procedure ClearLogBtnClick(Sender: TObject);
    procedure ClearSQLBtnClick(Sender: TObject);
    procedure ExecSqlBtnClick(Sender: TObject);
    procedure LoadBtnClick(Sender: TObject);
    procedure SelectTestClick(Sender: TObject);
  private
    { Private declarations }
    FDB: TMemDB;
    FSession: TMemDBSession;

    FTimeStamp: TDateTime;
    FArmed: boolean;
    procedure LogTimeIncr(S: string);

    //SQL NULL test infrastructure.
    procedure Arm;
    procedure RunTx(const Desc: string; Expect: TTxExpect; Body: TTxBody);
    procedure RestartDB(SQLNulls: boolean; DoCheckpoint: boolean);
    procedure DropTestEntities;

    //SQL NULL tests.
    procedure VerifyNewRowsNewMode(DB: TMemAPIDatabase);
    procedure VerifyNewRowsOldMode(DB: TMemAPIDatabase);
    procedure TestNullCompatLoading;
    procedure TestNullInIndices;
    procedure TestNullInFKs;
    procedure TestRevertOldModeCase;
  public
    { Public declarations }
  end;

var
  SQLFrm: TSQLFrm;

implementation

{$R *.fmx}

uses MemDB2TestForm, MemDB2TestMisc, MemDB2SQLApi, SQL92Data;

type
  ESQLNullTest = class(Exception);

const
  //All entities created by these tests start with this, so we only clean
  //up our own, and leave the main form's tables alone.
  TEST_PREFIX = 'SQLN_';
  ZERO_GUID: TGUID = '{00000000-0000-0000-0000-000000000000}';
  TEST_GUID: TGUID = '{6F9619FF-8B86-D011-B42D-00C04FC964FF}';

{ Test helpers (unit level, so anonymous methods can call them). }

procedure Check(Cond: boolean; const Msg: string);
begin
  if not Cond then
    raise ESQLNullTest.Create('Check failed: ' + Msg);
end;

function IntRec(V: integer): TMemDbFieldDataRec;
begin
  ClearUninitRec(result);
  result.FieldType := ftInteger;
  result.i32Val := V;
end;

function StrRec(const S: string): TMemDbFieldDataRec;
begin
  ClearUninitRec(result);
  result.FieldType := ftUnicodeString;
  result.sVal := S;
end;

function NullRec(FT: TMDBFieldType): TMemDbFieldDataRec;
begin
  ClearUninitRec(result);
  result.FieldType := FT;
  result.Null := true;
end;

function Recs1(const A: TMemDbFieldDataRec): TMemDbFieldDataRecs;
begin
  SetLength(result, 1);
  result[0] := A;
end;

function Recs2(const A, B: TMemDbFieldDataRec): TMemDbFieldDataRecs;
begin
  SetLength(result, 2);
  result[0] := A;
  result[1] := B;
end;

function Names2(const A, B: string): TMDBFieldNames;
begin
  SetLength(result, 2);
  result[0] := A;
  result[1] := B;
end;

function ApiData(DB: TMemAPIDatabase; const Name: string): TMemAPITableData;
begin
  result := DB.GetAPIObjectFromEntity(Name, APITableData, true) as TMemAPITableData;
end;

function ApiMeta(DB: TMemAPIDatabase; const Name: string): TMemAPITableMetadata;
begin
  result := DB.GetAPIObjectFromEntity(Name, APITableMetadata, true) as TMemAPITableMetadata;
end;

function ApiFK(DB: TMemAPIDatabase; const Name: string): TMemAPIForeignKey;
begin
  result := DB.GetAPIObjectFromEntity(Name, APIForeignKey, true) as TMemAPIForeignKey;
end;

//Append a row, writing only the fields named. Unnamed fields keep their
//append-time state (NULL in SQL mode, zero in compatibility mode).
procedure AppendRow(T: TMemAPITableData;
                    const Names: array of string;
                    const Recs: array of TMemDbFieldDataRec);
var
  i: integer;
begin
  Check(Length(Names) = Length(Recs), 'AppendRow: names / values mismatch');
  T.Append;
  for i := 0 to Pred(Length(Names)) do
    T.WriteField(Names[i], Recs[i]);
  T.Post;
end;

//Read a field. For blobs, only Null and size are returned (no buffer).
function ReadRec(T: TMemAPITableData; const Field: string; FT: TMDBFieldType): TMemDbFieldDataRec;
begin
  ClearUninitRec(result);
  result.FieldType := FT;
  T.ReadField(Field, result);
end;

procedure WriteBlob(T: TMemAPITableData; const Field: string; const Bytes: array of byte);
var
  R: TMemDbFieldDataRec;
begin
  ClearUninitRec(R);
  R.FieldType := ftBlob;
  if Length(Bytes) > 0 then
  begin
    GetMem(R.Data, Length(Bytes));
    Move(Bytes[0], R.Data^, Length(Bytes));
    R.size := Length(Bytes);
  end;
  try
    T.WriteField(Field, R);
  finally
    FreeMem(R.Data);
  end;
end;

function SeekId(T: TMemAPITableData; Id: integer): boolean;
begin
  result := T.FindByIndex('IdIdx', IntRec(Id));
end;

procedure DeleteId(T: TMemAPITableData; Id: integer);
begin
  Check(SeekId(T, Id), 'DeleteId: row ' + IntToStr(Id) + ' not found');
  T.Delete;
end;

function IndexAttrsOf(TM: TMemAPITableMetadata; const IdxName: string): TMDBIndexAttrs;
var
  Fields: TMDBFieldNames;
begin
  Check(TM.IndexInfo(IdxName, Fields, result), 'Index not found: ' + IdxName);
end;

procedure CheckNull(T: TMemAPITableData; const Field: string; FT: TMDBFieldType; const Msg: string);
var
  R: TMemDbFieldDataRec;
begin
  R := ReadRec(T, Field, FT);
  Check(R.Null, Msg + ' (' + Field + ' should be NULL)');
  if FT = ftBlob then
    Check(R.size = 0, Msg + ' (NULL blob ' + Field + ' should have size 0)');
end;

procedure CheckInt(T: TMemAPITableData; const Field: string; V: integer; const Msg: string);
var
  R: TMemDbFieldDataRec;
begin
  R := ReadRec(T, Field, ftInteger);
  Check((not R.Null) and (R.i32Val = V),
    Msg + ' (' + Field + ' should be ' + IntToStr(V) + ')');
end;

procedure CheckStr(T: TMemAPITableData; const Field: string; const S: string; const Msg: string);
var
  R: TMemDbFieldDataRec;
begin
  R := ReadRec(T, Field, ftUnicodeString);
  Check((not R.Null) and (R.sVal = S),
    Msg + ' (' + Field + ' should be ''' + S + ''')');
end;

procedure CheckBlob(T: TMemAPITableData; const Field: string; const Bytes: array of byte; const Msg: string);
var
  R: TMemDbFieldDataRec;
  Buf: pointer;
begin
  R := ReadRec(T, Field, ftBlob);
  Check(not R.Null, Msg + ' (blob ' + Field + ' should not be NULL)');
  Check(R.size = UInt64(Length(Bytes)), Msg + ' (blob ' + Field + ' wrong size)');
  if Length(Bytes) > 0 then
  begin
    GetMem(Buf, Length(Bytes));
    try
      R.Data := Buf;
      R.size := Length(Bytes);
      T.ReadField(Field, R);
      Check(R.size = UInt64(Length(Bytes)), Msg + ' (blob ' + Field + ' wrong size on copy)');
      Check(CompareMem(Buf, @Bytes[0], Length(Bytes)), Msg + ' (blob ' + Field + ' wrong content)');
    finally
      FreeMem(Buf);
    end;
  end;
end;

//Compatibility mode: a NULL must read back as a non-NULL zero value.
procedure CheckZero(T: TMemAPITableData; const Field: string; FT: TMDBFieldType; const Msg: string);
var
  R: TMemDbFieldDataRec;
  Zero: boolean;
begin
  R := ReadRec(T, Field, FT);
  Check(not R.Null, Msg + ' (' + Field + ' should not read as NULL in compatibility mode)');
  case FT of
    ftInteger: Zero := R.i32Val = 0;
    ftCardinal: Zero := R.u32Val = 0;
    ftInt64: Zero := R.i64Val = 0;
    ftUint64: Zero := R.u64Val = 0;
    ftUnicodeString: Zero := R.sVal = '';
    ftDouble: Zero := R.dVal = 0;
    ftBlob: Zero := R.size = 0;
    ftGuid: Zero := IsEqualGUID(R.gVal, ZERO_GUID);
  else
    Zero := false;
  end;
  Check(Zero, Msg + ' (' + Field + ' should read as zero)');
end;

{ TSQLFrm }

procedure TSQLFrm.FormCreate(Sender: TObject);
begin
{$IFOPT C-}
  FreeAndNil(DbgLabel);
{$ENDIF}
end;

procedure TSQLFrm.FormHide(Sender: TObject);
begin
  FreeAndNil(FSession);
  FreeAndNil(FDB);
end;

procedure TSQLFrm.FormShow(Sender: TObject);
var
  StartOpts: TMemDBStartOptions;
begin
  FTimeStamp := Now;
  StartOpts := DefaultStartupOpts;
  StartOpts.RootLocation := DB_LOCATION;
  //This form is for SQL work, so open in SQL NULL mode. The main form
  //re-opens the DB in compatibility mode when this form closes.
  StartOpts.Compat.SQLHandleNulls := true;
  StartOpts.Compat.SQLErrorOptions := []; //No errors, all warnings.
  FDB := TMemDB.Create;
  FDB.InitDB(StartOpts);
  LogTimeIncr('DB re-started...');
  FSession := FDB.StartSession;
  LogTimeIncr('Session running.');
end;

procedure TSQLFrm.LoadBtnClick(Sender: TObject);
var
  FS: TFileStream;
  FileName: string;
  OD: TOpenDialog;

begin
  OD := TOpenDialog.Create(self);
  try
    if OD.Execute then
    begin
      FileName := OD.FileName;
      FS := TFileStream.Create(FileName, fmOpenRead);
      try
        SQLMemo.Lines.LoadFromStream(FS);
      finally
        FS.Free;
      end;
    end;
  finally
    OD.Free;
  end;
end;

procedure TSqlFrm.LogTimeIncr(S: string);
var
  N: TDateTime;
  ElapsedD: double;
  TimeS: string;
begin
  N := Now;
  ElapsedD := N - FTimeStamp;
  TimeS := ElapsedToTimeStr(ElapsedD);
  ResMemo.Lines.Add(TimeS + ' ' + S);
  FTimeStamp := N;
end;

{ SQL NULL test infrastructure }

procedure TSQLFrm.Arm;
begin
  //Call immediately before the API call that is expected to be refused,
  //so that an unrelated API error earlier in the body is not mistaken
  //for the expected one.
  FArmed := true;
end;

procedure TSQLFrm.RunTx(const Desc: string; Expect: TTxExpect; Body: TTxBody);
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  Committing: boolean;
begin
  FArmed := false;
  Committing := false;
  Trans := FSession.StartTransaction(amWriteExclusive, amLazyWrite, ilReadRepeatable);
  try
    DBAPI := Trans.GetAPI;
    try
      Body(DBAPI);
    finally
      DBAPI.Free;
    end;
    Committing := true;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if (not Committing) and (Expect = txFailAPI) and FArmed
        and (E is EMemDBAPIException) then
      begin
        LogTimeIncr('OK (refused as expected): ' + Desc + ' [' + E.Message + ']');
        Application.ProcessMessages;
        exit;
      end;
      if Committing and (Expect = txFailCommit) and (E is EMemDBConsistencyException) then
      begin
        LogTimeIncr('OK (commit failed as expected): ' + Desc + ' [' + E.Message + ']');
        Application.ProcessMessages;
        exit;
      end;
      LogTimeIncr('FAILED: ' + Desc + ' - unexpected ' + E.ClassName + ': ' + E.Message);
      raise;
    end;
  end;
  if Expect <> txOK then
  begin
    LogTimeIncr('FAILED: ' + Desc + ' - succeeded, but should have failed.');
    raise ESQLNullTest.Create(Desc + ': succeeded, but should have failed.');
  end;
  LogTimeIncr('OK: ' + Desc);
  Application.ProcessMessages;
end;

procedure TSQLFrm.RestartDB(SQLNulls: boolean; DoCheckpoint: boolean);
var
  StartOpts: TMemDBStartOptions;
  ModeS: string;
begin
  if SQLNulls then
    ModeS := 'SQL NULL mode'
  else
    ModeS := 'compatibility (no NULLs) mode';
  if DoCheckpoint then
  begin
    if FDB.Checkpoint then
      LogTimeIncr('Checkpoint OK.')
    else
      raise ESQLNullTest.Create('Could not checkpoint for reload test.');
  end;
  FreeAndNil(FSession);
  FDB.StopDB;
  StartOpts := DefaultStartupOpts;
  StartOpts.RootLocation := DB_LOCATION;
  StartOpts.Compat.SQLHandleNulls := SQLNulls;
  StartOpts.Compat.SQLErrorOptions := []; //No errors, all warnings.
  FDB.InitDB(StartOpts);
  FSession := FDB.StartSession;
  if DoCheckpoint then
    LogTimeIncr('DB reloaded from checkpoint in ' + ModeS + '.')
  else
    LogTimeIncr('DB reloaded from journal in ' + ModeS + '.');
  Application.ProcessMessages;
end;

procedure TSQLFrm.ClearLogBtnClick(Sender: TObject);
begin
  ResMemo.Lines.Clear;
end;

procedure TSQLFrm.ClearSQLBtnClick(Sender: TObject);
begin
  SQLMemo.Lines.Clear;
end;

procedure TSQLFrm.DropTestEntities;
begin
  RunTx('Remove previous SQL NULL test entities', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      Names: TStringList;
      Obj: TMemDBTransactedAPI;
      i: integer;
    begin
      Names := DB.GetEntityNames;
      try
        //Foreign keys first, then tables.
        for i := 0 to Pred(Names.Count) do
          if Pos(TEST_PREFIX, Names[i]) = 1 then
          begin
            Obj := DB.GetAPIObjectFromEntity(Names[i], APIForeignKey);
            if Assigned(Obj) then
            begin
              Obj.Free;
              DB.DeleteTableOrKey(Names[i]);
            end;
          end;
        for i := 0 to Pred(Names.Count) do
          if Pos(TEST_PREFIX, Names[i]) = 1 then
          begin
            Obj := DB.GetAPIObjectFromEntity(Names[i], APITableMetadata);
            if Assigned(Obj) then
            begin
              Obj.Free;
              DB.DeleteTableOrKey(Names[i]);
            end;
          end;
      finally
        Names.Free;
      end;
    end);
end;

procedure TSQLFrm.ExecSqlBtnClick(Sender: TObject);
var
  SQLAPI: TMemAPISQL;
  OutLines: TStrings;
  Result: TSqlVal;
begin
  OutLines := nil;
  SQLAPI := FSession.GetSQLAPI;
  try
    Result := SQLAPI.ExecSQL(SQLMemo.Lines, OutLines, false);
    Result.Release;
    ResMemo.Lines.Assign(OutLines);
  finally
    OutLines.Free;
    SQLAPI.Free;
  end;
end;

{ SQL NULL tests }

//Rows in SQLN_New, as written in SQL NULL mode:
// 1: Id only, everything else NULL.
// 2: IVal = 5, SVal = 'x', BVal = 4 bytes.
// 3: IVal, SVal written explicitly as NULL; BVal NULL.
// 4: BVal written as a non-NULL empty blob; IVal, SVal NULL.
procedure TSQLFrm.VerifyNewRowsNewMode(DB: TMemAPIDatabase);
var
  T: TMemAPITableData;
begin
  T := ApiData(DB, 'SQLN_New');
  try
    Check(SeekId(T, 1), 'Row 1 missing');
    CheckNull(T, 'IVal', ftInteger, 'Row 1');
    CheckNull(T, 'SVal', ftUnicodeString, 'Row 1');
    CheckNull(T, 'BVal', ftBlob, 'Row 1');

    Check(SeekId(T, 2), 'Row 2 missing');
    CheckInt(T, 'IVal', 5, 'Row 2');
    CheckStr(T, 'SVal', 'x', 'Row 2');
    CheckBlob(T, 'BVal', [1, 2, 3, 4], 'Row 2');

    Check(SeekId(T, 3), 'Row 3 missing');
    CheckNull(T, 'IVal', ftInteger, 'Row 3');
    CheckNull(T, 'SVal', ftUnicodeString, 'Row 3');
    CheckNull(T, 'BVal', ftBlob, 'Row 3');

    Check(SeekId(T, 4), 'Row 4 missing');
    CheckNull(T, 'IVal', ftInteger, 'Row 4');
    CheckBlob(T, 'BVal', [], 'Row 4 (empty, not NULL)');
  finally
    T.Free;
  end;
end;

//The same rows, read through a compatibility mode API.
procedure TSQLFrm.VerifyNewRowsOldMode(DB: TMemAPIDatabase);
var
  T: TMemAPITableData;
begin
  T := ApiData(DB, 'SQLN_New');
  try
    Check(SeekId(T, 1), 'Row 1 missing');
    CheckZero(T, 'IVal', ftInteger, 'Row 1');
    CheckZero(T, 'SVal', ftUnicodeString, 'Row 1');
    CheckZero(T, 'BVal', ftBlob, 'Row 1');

    Check(SeekId(T, 2), 'Row 2 missing');
    CheckInt(T, 'IVal', 5, 'Row 2');
    CheckStr(T, 'SVal', 'x', 'Row 2');
    CheckBlob(T, 'BVal', [1, 2, 3, 4], 'Row 2');

    Check(SeekId(T, 3), 'Row 3 missing');
    CheckZero(T, 'IVal', ftInteger, 'Row 3');
    CheckZero(T, 'SVal', ftUnicodeString, 'Row 3');

    Check(SeekId(T, 4), 'Row 4 missing');
    CheckBlob(T, 'BVal', [], 'Row 4');
  finally
    T.Free;
  end;
end;

procedure TSQLFrm.TestNullCompatLoading;
begin
  LogTimeIncr('--- NULL compatibility: loading and saving ---');

  //1. Compatibility mode: no NULLs anywhere.
  RestartDB(false, false);

  RunTx('Compat: create table and indexes', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      DB.CreateTable('SQLN_Basic');
      TM := ApiMeta(DB, 'SQLN_Basic');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('IVal', ftInteger);
        TM.CreateField('SVal', ftUnicodeString);
        TM.CreateField('BVal', ftBlob);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique]);
        TM.CreateIndex('IValIdx', 'IVal', []);
      finally
        TM.Free;
      end;
    end);

  RunTx('Compat: indexes get iaNotNull implicitly', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      TM := ApiMeta(DB, 'SQLN_Basic');
      try
        Check(IndexAttrsOf(TM, 'IdIdx') = [iaUnique, iaNotNull], 'IdIdx attrs');
        Check(IndexAttrsOf(TM, 'IValIdx') = [iaNotNull], 'IValIdx attrs');
      finally
        TM.Free;
      end;
    end);

  RunTx('Compat: append rows writing only Id', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      i: integer;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        for i := 1 to 3 do
          AppendRow(T, ['Id'], [IntRec(i)]);
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: unwritten fields are zero, not NULL', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        CheckZero(T, 'IVal', ftInteger, 'Compat row 1');
        CheckZero(T, 'SVal', ftUnicodeString, 'Compat row 1');
        CheckZero(T, 'BVal', ftBlob, 'Compat row 1');
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: writing a NULL is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        Arm;
        T.WriteField('IVal', NullRec(ftInteger));
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: writing a NULL blob is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        Arm;
        T.WriteField('BVal', NullRec(ftBlob));
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: searching for a NULL is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        Arm;
        T.FindByIndex('IValIdx', NullRec(ftInteger));
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: edge search for a NULL is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        Arm;
        T.FindEdgeByIndex(ptFirst, 'IValIdx', NullRec(ftInteger));
      finally
        T.Free;
      end;
    end);

  //2. Same DB, now in SQL NULL mode.
  RestartDB(true, false);

  RunTx('SQL: rows written in compat mode are still non-NULL', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      TM: TMemAPITableMetadata;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        CheckInt(T, 'IVal', 0, 'Compat row 1 in SQL mode');
        CheckStr(T, 'SVal', '', 'Compat row 1 in SQL mode');
        CheckBlob(T, 'BVal', [], 'Compat row 1 in SQL mode');
      finally
        T.Free;
      end;
      TM := ApiMeta(DB, 'SQLN_Basic');
      try
        Check(iaNotNull in IndexAttrsOf(TM, 'IValIdx'), 'Compat index keeps iaNotNull');
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: NULL into compat-created (iaNotNull) index fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Basic');
      try
        AppendRow(T, ['Id'], [IntRec(4)]); //IVal NULL.
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: create table and indexes', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      DB.CreateTable('SQLN_New');
      TM := ApiMeta(DB, 'SQLN_New');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('IVal', ftInteger);
        TM.CreateField('SVal', ftUnicodeString);
        TM.CreateField('BVal', ftBlob);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateIndex('IValIdx', 'IVal', []);
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: no implicit iaNotNull', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      TM := ApiMeta(DB, 'SQLN_New');
      try
        Check(IndexAttrsOf(TM, 'IValIdx') = [], 'IValIdx attrs');
        Check(IndexAttrsOf(TM, 'IdIdx') = [iaUnique, iaNotNull], 'IdIdx attrs');
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: append rows containing NULLs', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_New');
      try
        AppendRow(T, ['Id'], [IntRec(1)]);

        T.Append;
        T.WriteField('Id', IntRec(2));
        T.WriteField('IVal', IntRec(5));
        T.WriteField('SVal', StrRec('x'));
        WriteBlob(T, 'BVal', [1, 2, 3, 4]);
        T.Post;

        AppendRow(T, ['Id', 'IVal', 'SVal'],
          [IntRec(3), NullRec(ftInteger), NullRec(ftUnicodeString)]);

        T.Append;
        T.WriteField('Id', IntRec(4));
        WriteBlob(T, 'BVal', []);
        T.Post;
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: NULLs read back in same session', txOK,
    procedure(DB: TMemAPIDatabase)
    begin
      VerifyNewRowsNewMode(DB);
    end);

  RestartDB(true, false);
  RunTx('SQL: NULLs survive journal replay', txOK,
    procedure(DB: TMemAPIDatabase)
    begin
      VerifyNewRowsNewMode(DB);
    end);

  RestartDB(true, true);
  RunTx('SQL: NULLs survive checkpoint reload', txOK,
    procedure(DB: TMemAPIDatabase)
    begin
      VerifyNewRowsNewMode(DB);
    end);

  //3. Back to compatibility mode, over data containing NULLs.
  RestartDB(false, false);
  RunTx('Compat: NULLs read as zero (journal load)', txOK,
    procedure(DB: TMemAPIDatabase)
    begin
      VerifyNewRowsOldMode(DB);
    end);

  RestartDB(false, true);
  RunTx('Compat: NULLs read as zero (checkpoint load)', txOK,
    procedure(DB: TMemAPIDatabase)
    begin
      VerifyNewRowsOldMode(DB);
    end);

  RunTx('Compat: edit one field of a row containing NULLs', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_New');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        T.WriteField('SVal', StrRec('old'));
        T.Post;
      finally
        T.Free;
      end;
    end);

  RestartDB(true, false);
  RunTx('SQL: untouched NULLs survive a compat-mode edit', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_New');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        CheckStr(T, 'SVal', 'old', 'Row 1 edited field');
        CheckNull(T, 'IVal', ftInteger, 'Row 1 untouched field');
        CheckNull(T, 'BVal', ftBlob, 'Row 1 untouched blob');
      finally
        T.Free;
      end;
    end);
end;

procedure TSQLFrm.TestNullInIndices;
begin
  LogTimeIncr('--- NULLs and indexes ---');
  RestartDB(true, false);

  RunTx('SQL: create index test tables', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      DB.CreateTable('SQLN_Idx');
      TM := ApiMeta(DB, 'SQLN_Idx');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('A', ftInteger);
        TM.CreateField('S', ftUnicodeString);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateIndex('UA', 'A', [iaUnique]);
        TM.CreateIndex('AIdx', 'A', []);
      finally
        TM.Free;
      end;

      DB.CreateTable('SQLN_Idx2');
      TM := ApiMeta(DB, 'SQLN_Idx2');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('A', ftInteger);
        TM.CreateField('B', ftInteger);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateMultiFieldIndex('UAB', Names2('A', 'B'), [iaUnique]);
      finally
        TM.Free;
      end;

      DB.CreateTable('SQLN_Idx3');
      TM := ApiMeta(DB, 'SQLN_Idx3');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('A', ftInteger);
        TM.CreateField('Z', ftInteger);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateIndex('NNA', 'A', [iaNotNull]);
        TM.CreateIndex('NZ', 'Z', [iaNotZero]);
      finally
        TM.Free;
      end;
    end);

  //Unique, single field.
  RunTx('SQL: unique index allows several NULLs', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        AppendRow(T, ['Id'], [IntRec(1)]);
        AppendRow(T, ['Id'], [IntRec(2)]);
        AppendRow(T, ['Id', 'A'], [IntRec(3), IntRec(7)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: unique index still rejects duplicate values', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        AppendRow(T, ['Id', 'A'], [IntRec(4), IntRec(7)]);
      finally
        T.Free;
      end;
    end);

  //Ordering and lookup.
  RunTx('SQL: NULLs sort first, values after', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        Check(T.Locate(ptFirst, 'AIdx'), 'AIdx first');
        CheckNull(T, 'A', ftInteger, 'First row by AIdx');
        Check(T.Locate(ptLast, 'AIdx'), 'AIdx last');
        CheckInt(T, 'A', 7, 'Last row by AIdx');
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: index lookup of NULL finds all NULL rows', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      Count: integer;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        Check(T.FindByIndex('AIdx', NullRec(ftInteger)), 'Find NULL');
        CheckNull(T, 'A', ftInteger, 'Found row');
        Check(T.FindEdgeByIndex(ptFirst, 'AIdx', NullRec(ftInteger)), 'Find NULL edge');
        Count := 0;
        while T.RowSelected and ReadRec(T, 'A', ftInteger).Null do
        begin
          Inc(Count);
          T.Locate(ptNext, 'AIdx');
        end;
        Check(Count = 2, 'Expected 2 NULL rows, got ' + IntToStr(Count));
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: adding an iaNotNull index over NULL data fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      TM := ApiMeta(DB, 'SQLN_Idx');
      try
        TM.CreateIndex('NNA', 'A', [iaNotNull]);
      finally
        TM.Free;
      end;
    end);

  //Unique, composite.
  RunTx('SQL: composite unique allows partly / fully NULL duplicates', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx2');
      try
        AppendRow(T, ['Id', 'A'], [IntRec(1), IntRec(1)]);
        AppendRow(T, ['Id', 'A'], [IntRec(2), IntRec(1)]);
        AppendRow(T, ['Id'], [IntRec(3)]);
        AppendRow(T, ['Id'], [IntRec(4)]);
        AppendRow(T, ['Id', 'A', 'B'], [IntRec(5), IntRec(1), IntRec(2)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: composite unique rejects full duplicates', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx2');
      try
        AppendRow(T, ['Id', 'A', 'B'], [IntRec(6), IntRec(1), IntRec(2)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: composite lookup with a NULL part', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx2');
      try
        Check(T.FindByMultiFieldIndex('UAB', Recs2(IntRec(1), NullRec(ftInteger))),
          'Find (1, NULL)');
        CheckInt(T, 'A', 1, 'Found (1, NULL)');
        CheckNull(T, 'B', ftInteger, 'Found (1, NULL)');
      finally
        T.Free;
      end;
    end);

  //NotNull and NotZero.
  RunTx('SQL: iaNotNull index rejects NULL', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx3');
      try
        AppendRow(T, ['Id', 'Z'], [IntRec(1), IntRec(1)]); //A NULL.
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: iaNotZero index accepts NULL (NULL is not zero)', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx3');
      try
        AppendRow(T, ['Id', 'A'], [IntRec(1), IntRec(1)]); //Z NULL.
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: iaNotZero index still rejects zero', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx3');
      try
        AppendRow(T, ['Id', 'A', 'Z'], [IntRec(2), IntRec(2), IntRec(0)]);
      finally
        T.Free;
      end;
    end);

  //Same again after reload.
  RestartDB(true, true);

  RunTx('SQL reload: unique index still allows NULLs', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        AppendRow(T, ['Id'], [IntRec(5)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL reload: unique index still rejects duplicates', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        AppendRow(T, ['Id', 'A'], [IntRec(6), IntRec(7)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL reload: NULLs still sort first', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        Check(T.Locate(ptFirst, 'AIdx'), 'AIdx first');
        CheckNull(T, 'A', ftInteger, 'First row by AIdx');
      finally
        T.Free;
      end;
    end);

  //Compatibility mode over tables / indexes that contain NULLs.
  RestartDB(false, false);

  RunTx('Compat: two appended rows are both zero, so unique index sees duplicates', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        AppendRow(T, ['Id'], [IntRec(10)]);
        AppendRow(T, ['Id'], [IntRec(11)]);
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: one appended (zero) row is fine', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        AppendRow(T, ['Id'], [IntRec(10)]);
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: lookup of zero finds the zero row, not the NULL rows', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        Check(T.FindByIndex('AIdx', IntRec(0)), 'Find zero');
        CheckInt(T, 'Id', 10, 'Zero row');
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: iterating an index presents NULLs as zero', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Idx');
      try
        Check(T.Locate(ptFirst, 'AIdx'), 'AIdx first');
        CheckZero(T, 'A', ftInteger, 'First row by AIdx');
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: new index over a column with NULLs gets iaNotNull and fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      TM := ApiMeta(DB, 'SQLN_Idx');
      try
        TM.CreateIndex('SIdx', 'S', []);
      finally
        TM.Free;
      end;
    end);

  RunTx('Compat: new index over a column without NULLs is fine', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      TM := ApiMeta(DB, 'SQLN_Idx');
      try
        TM.CreateIndex('IdIdx2', 'Id', []);
        Check(IndexAttrsOf(TM, 'IdIdx2') = [iaNotNull], 'IdIdx2 attrs');
      finally
        TM.Free;
      end;
    end);
end;

procedure TSQLFrm.TestNullInFKs;
begin
  LogTimeIncr('--- NULLs and foreign keys ---');
  RestartDB(true, false);

  RunTx('SQL: create parent / child tables', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      DB.CreateTable('SQLN_Par');
      TM := ApiMeta(DB, 'SQLN_Par');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('P1', ftInteger);
        TM.CreateField('P2', ftInteger);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateIndex('PK1', 'P1', [iaUnique, iaNotNull]);
        TM.CreateMultiFieldIndex('PK12', Names2('P1', 'P2'), [iaUnique, iaNotNull]);
        TM.CreateIndex('PU2', 'P2', [iaUnique]); //Unique, but NULLs allowed.
      finally
        TM.Free;
      end;

      DB.CreateTable('SQLN_Chd');
      TM := ApiMeta(DB, 'SQLN_Chd');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('C1', ftInteger);
        TM.CreateField('C2', ftInteger);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateIndex('C1Idx', 'C1', []);
        TM.CreateMultiFieldIndex('C12Idx', Names2('C1', 'C2'), []);
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: parent rows (1,10) (2,20) (3,30)', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      i: integer;
    begin
      T := ApiData(DB, 'SQLN_Par');
      try
        for i := 1 to 3 do
          AppendRow(T, ['Id', 'P1', 'P2'], [IntRec(i), IntRec(i), IntRec(i * 10)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: referenced index without iaNotNull is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      DB.CreateForeignKey('SQLN_FKBad');
      FK := ApiFK(DB, 'SQLN_FKBad');
      try
        Arm;
        FK.SetReferencedParent('SQLN_Par', 'PU2');
      finally
        FK.Free;
      end;
    end);

  //Single field FK.
  RunTx('SQL: single-field FK is created non-strict', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      DB.CreateForeignKey('SQLN_FK1');
      FK := ApiFK(DB, 'SQLN_FK1');
      try
        FK.SetReferencingChild('SQLN_Chd', 'C1Idx');
        FK.SetReferencedParent('SQLN_Par', 'PK1');
        Check(not FK.GetStrictMatch, 'SQL mode FK should default non-strict');
      finally
        FK.Free;
      end;
    end);

  RunTx('SQL: child with NULL key passes', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id'], [IntRec(1)]);                    //(NULL, NULL)
        AppendRow(T, ['Id', 'C1'], [IntRec(2), IntRec(1)]);   //(1, NULL)
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: child with unmatched key fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1'], [IntRec(3), IntRec(99)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: deleting a referenced parent fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Par');
      try
        DeleteId(T, 1);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: deleting an unreferenced parent is fine', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Par');
      try
        DeleteId(T, 3);
      finally
        T.Free;
      end;
    end);

  //Composite FK. Children so far: (NULL, NULL), (1, NULL).
  RunTx('SQL: composite FK over partly NULL children (non-strict)', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      DB.CreateForeignKey('SQLN_FK2');
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        FK.SetReferencingChild('SQLN_Chd', 'C12Idx');
        FK.SetReferencedParent('SQLN_Par', 'PK12');
        Check(not FK.GetStrictMatch, 'SQL mode FK should default non-strict');
      finally
        FK.Free;
      end;
    end);

  RunTx('SQL non-strict: partly NULL child needs no parent', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C2'], [IntRec(4), IntRec(77)]);  //(NULL, 77)
      finally
        T.Free;
      end;
    end);

  RunTx('SQL non-strict: full key that matches passes', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1', 'C2'], [IntRec(5), IntRec(2), IntRec(20)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL non-strict: full key without parent fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1', 'C2'], [IntRec(6), IntRec(2), IntRec(21)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: flipping to strict with partly NULL children fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        FK.SetStrictMatch(true);
      finally
        FK.Free;
      end;
    end);

  RunTx('SQL: remove partly NULL children and flip to strict, same transaction', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      FK: TMemAPIForeignKey;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        DeleteId(T, 2); //(1, NULL)
        DeleteId(T, 4); //(NULL, 77)
      finally
        T.Free;
      end;
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        FK.SetStrictMatch(true);
      finally
        FK.Free;
      end;
    end);

  RunTx('SQL strict: all NULL child passes (MATCH FULL)', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id'], [IntRec(7)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL strict: partly NULL child fails', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1'], [IntRec(8), IntRec(1)]);
      finally
        T.Free;
      end;
    end);

  //Strictness changes combined with child layout changes.
  RunTx('SQL: flip to non-strict plus child layout change', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
      TM: TMemAPITableMetadata;
    begin
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        FK.SetStrictMatch(false);
      finally
        FK.Free;
      end;
      TM := ApiMeta(DB, 'SQLN_Chd');
      try
        TM.CreateField('Extra1', ftInteger);
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL non-strict again: partly NULL child passes', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1'], [IntRec(9), IntRec(1)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: flip to strict plus child layout change, partly NULL child present', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
      TM: TMemAPITableMetadata;
    begin
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        FK.SetStrictMatch(true);
      finally
        FK.Free;
      end;
      TM := ApiMeta(DB, 'SQLN_Chd');
      try
        TM.CreateField('Extra2', ftInteger);
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: remove the partly NULL child', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        DeleteId(T, 9);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: flip to strict plus child layout change (add and drop fields)', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
      TM: TMemAPITableMetadata;
    begin
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        FK.SetStrictMatch(true);
      finally
        FK.Free;
      end;
      TM := ApiMeta(DB, 'SQLN_Chd');
      try
        TM.CreateField('Extra2', ftInteger);
        TM.DeleteField('Extra1');
      finally
        TM.Free;
      end;
    end);

  //Creating an FK in the same transaction as a child layout change.
  RunTx('SQL: drop FK1', txOK,
    procedure(DB: TMemAPIDatabase)
    begin
      DB.DeleteTableOrKey('SQLN_FK1');
    end);

  RunTx('SQL: re-create FK1 plus child layout change, NULL children present', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
      TM: TMemAPITableMetadata;
    begin
      DB.CreateForeignKey('SQLN_FK1');
      FK := ApiFK(DB, 'SQLN_FK1');
      try
        FK.SetReferencingChild('SQLN_Chd', 'C1Idx');
        FK.SetReferencedParent('SQLN_Par', 'PK1');
      finally
        FK.Free;
      end;
      TM := ApiMeta(DB, 'SQLN_Chd');
      try
        TM.CreateField('Extra3', ftInteger);
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: field added to existing rows', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        //Current behaviour: AdjustTableStructureForMetadata fills an added
        //field with zero, not NULL, in both modes. SQL's ALTER TABLE ADD
        //COLUMN would give NULL. Change this check if that changes.
        CheckInt(T, 'Extra3', 0, 'Added field');
      finally
        T.Free;
      end;
    end);

  //Reload.
  RestartDB(true, true);

  RunTx('SQL reload: FK strictness preserved', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      FK := ApiFK(DB, 'SQLN_FK1');
      try
        Check(not FK.GetStrictMatch, 'FK1 should be non-strict');
      finally
        FK.Free;
      end;
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        Check(FK.GetStrictMatch, 'FK2 should be strict');
      finally
        FK.Free;
      end;
    end);

  RunTx('SQL reload: strict FK still rejects partly NULL child', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1'], [IntRec(10), IntRec(1)]);
      finally
        T.Free;
      end;
    end);

  RunTx('SQL reload: all NULL child still passes', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id'], [IntRec(11)]);
      finally
        T.Free;
      end;
    end);

  //Compatibility mode over FKs and NULL children.
  RestartDB(false, false);

  RunTx('Compat: existing FK strictness unchanged', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      FK := ApiFK(DB, 'SQLN_FK1');
      try
        Check(not FK.GetStrictMatch, 'FK1 should still be non-strict');
      finally
        FK.Free;
      end;
      FK := ApiFK(DB, 'SQLN_FK2');
      try
        Check(FK.GetStrictMatch, 'FK2 should still be strict');
      finally
        FK.Free;
      end;
    end);

  RunTx('Compat: appended child is zero, so must match a zero parent (fails)', txFailCommit,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id'], [IntRec(12)]);
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: valid child row', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Chd');
      try
        AppendRow(T, ['Id', 'C1', 'C2'], [IntRec(12), IntRec(2), IntRec(20)]);
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: new FK is created strict, over NULL children', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      DB.CreateForeignKey('SQLN_FK3');
      FK := ApiFK(DB, 'SQLN_FK3');
      try
        FK.SetReferencingChild('SQLN_Chd', 'C1Idx');
        FK.SetReferencedParent('SQLN_Par', 'PK1');
        Check(FK.GetStrictMatch, 'Compat mode FK should be strict');
      finally
        FK.Free;
      end;
    end);

  RestartDB(true, false);

  RunTx('SQL: compat-created FK still strict', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      FK: TMemAPIForeignKey;
    begin
      FK := ApiFK(DB, 'SQLN_FK3');
      try
        Check(FK.GetStrictMatch, 'FK3 should be strict');
      finally
        FK.Free;
      end;
    end);
end;

procedure TSQLFrm.TestRevertOldModeCase;
var
  OldModeChecks: TTxBody;
begin
  LogTimeIncr('--- Reverting to compatibility mode ---');
  RestartDB(true, false);

  RunTx('SQL: create table with every field type', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      TM: TMemAPITableMetadata;
    begin
      DB.CreateTable('SQLN_Rev');
      TM := ApiMeta(DB, 'SQLN_Rev');
      try
        TM.CreateField('Id', ftInteger);
        TM.CreateField('I32', ftInteger);
        TM.CreateField('U32', ftCardinal);
        TM.CreateField('I64', ftInt64);
        TM.CreateField('U64', ftUint64);
        TM.CreateField('S', ftUnicodeString);
        TM.CreateField('D', ftDouble);
        TM.CreateField('B', ftBlob);
        TM.CreateField('G', ftGuid);
        TM.CreateIndex('IdIdx', 'Id', [iaUnique, iaNotNull]);
        TM.CreateIndex('I32Idx', 'I32', []);
      finally
        TM.Free;
      end;
    end);

  RunTx('SQL: row 1 all NULL, row 2 all values', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      R: TMemDbFieldDataRec;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        AppendRow(T, ['Id'], [IntRec(1)]);

        T.Append;
        T.WriteField('Id', IntRec(2));
        T.WriteField('I32', IntRec(-5));
        ClearUninitRec(R);
        R.FieldType := ftCardinal;
        R.u32Val := 5;
        T.WriteField('U32', R);
        ClearUninitRec(R);
        R.FieldType := ftInt64;
        R.i64Val := -1234567890123;
        T.WriteField('I64', R);
        ClearUninitRec(R);
        R.FieldType := ftUint64;
        R.u64Val := 1234567890123;
        T.WriteField('U64', R);
        T.WriteField('S', StrRec('hello'));
        ClearUninitRec(R);
        R.FieldType := ftDouble;
        R.dVal := 1.5;
        T.WriteField('D', R);
        WriteBlob(T, 'B', [9, 8, 7]);
        ClearUninitRec(R);
        R.FieldType := ftGuid;
        R.gVal := TEST_GUID;
        T.WriteField('G', R);
        T.Post;
      finally
        T.Free;
      end;
    end);

  OldModeChecks :=
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
      R: TMemDbFieldDataRec;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        CheckZero(T, 'I32', ftInteger, 'Row 1');
        CheckZero(T, 'U32', ftCardinal, 'Row 1');
        CheckZero(T, 'I64', ftInt64, 'Row 1');
        CheckZero(T, 'U64', ftUint64, 'Row 1');
        CheckZero(T, 'S', ftUnicodeString, 'Row 1');
        CheckZero(T, 'D', ftDouble, 'Row 1');
        CheckZero(T, 'B', ftBlob, 'Row 1');
        CheckZero(T, 'G', ftGuid, 'Row 1');

        Check(SeekId(T, 2), 'Row 2 missing');
        CheckInt(T, 'I32', -5, 'Row 2');
        R := ReadRec(T, 'U32', ftCardinal);
        Check((not R.Null) and (R.u32Val = 5), 'Row 2 U32');
        R := ReadRec(T, 'I64', ftInt64);
        Check((not R.Null) and (R.i64Val = -1234567890123), 'Row 2 I64');
        R := ReadRec(T, 'U64', ftUint64);
        Check((not R.Null) and (R.u64Val = 1234567890123), 'Row 2 U64');
        CheckStr(T, 'S', 'hello', 'Row 2');
        R := ReadRec(T, 'D', ftDouble);
        Check((not R.Null) and (R.dVal = 1.5), 'Row 2 D');
        CheckBlob(T, 'B', [9, 8, 7], 'Row 2');
        R := ReadRec(T, 'G', ftGuid);
        Check((not R.Null) and IsEqualGUID(R.gVal, TEST_GUID), 'Row 2 G');
      finally
        T.Free;
      end;
    end;

  RestartDB(false, false);
  RunTx('Compat (journal load): every type reads NULL as zero', txOK, OldModeChecks);

  RestartDB(false, true);
  RunTx('Compat (checkpoint load): every type reads NULL as zero', txOK, OldModeChecks);

  RunTx('Compat: multi-field search with a NULL is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Arm;
        T.FindByMultiFieldIndex('I32Idx', Recs1(NullRec(ftInteger)));
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: multi-field edge search with a NULL is refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Arm;
        T.FindEdgeByMultiFieldIndex(ptFirst, 'I32Idx', Recs1(NullRec(ftInteger)));
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: writing NULL into an existing NULL field is still refused', txFailAPI,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        Arm;
        T.WriteField('S', NullRec(ftUnicodeString));
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: writing a value over a NULL makes it non-NULL', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        T.WriteField('S', StrRec('set in compat'));
        WriteBlob(T, 'B', [5]);
        T.Post;
      finally
        T.Free;
      end;
    end);

  RunTx('Compat: append a row (fields zero, not NULL)', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        AppendRow(T, ['Id'], [IntRec(3)]); //Zeros, in compat mode.
      finally
        T.Free;
      end;
    end);

  RestartDB(true, false);

  RunTx('SQL: compat-mode writes are values; other NULLs untouched', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Check(SeekId(T, 1), 'Row 1 missing');
        CheckStr(T, 'S', 'set in compat', 'Row 1');
        CheckBlob(T, 'B', [5], 'Row 1');
        CheckNull(T, 'I32', ftInteger, 'Row 1');
        CheckNull(T, 'G', ftGuid, 'Row 1');

        Check(SeekId(T, 3), 'Row 3 missing');
        CheckInt(T, 'I32', 0, 'Compat-appended row 3');
      finally
        T.Free;
      end;
    end);

  RunTx('SQL: delete rows containing NULLs', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        DeleteId(T, 1);
        DeleteId(T, 3);
      finally
        T.Free;
      end;
    end);

  RestartDB(false, true);

  RunTx('Compat: deleted rows stay deleted after reload', txOK,
    procedure(DB: TMemAPIDatabase)
    var
      T: TMemAPITableData;
    begin
      T := ApiData(DB, 'SQLN_Rev');
      try
        Check(not SeekId(T, 1), 'Row 1 should be gone');
        Check(not SeekId(T, 3), 'Row 3 should be gone');
        Check(SeekId(T, 2), 'Row 2 should remain');
      finally
        T.Free;
      end;
    end);
end;

//SELECT execution tests.
//
//Sample data (SQL NULL mode, so unwritten / NullRec fields are NULL):
//
// SQLN_DEPT                  SQLN_EMP
// DEPTID DNAME               EMPID ENAME DEPTID SALARY MGRID
// ------ -----               ----- ----- ------ ------ -----
//   10   Sales                 1   Alice   10   50000  NULL
//   20   Eng                   2   Bob     10   40000    1
//   30   Admin                 3   Carol   20   60000  NULL
//                              4   Dave    20   NULL     3
//                              5   Eve    NULL  30000    1
//
//Dept 30 has no employees, Eve has no dept, Dave has no salary: enough to
//exercise outer joins, NOT IN / NULL, and three valued logic.
//
//Each query is checked for row count, and optionally column count. A
//mismatch is logged but does not stop the run, so you can see how far the
//engine has got. Query is for a query expected to succeed, QueryErr for
//one expected to be rejected (parse or evaluation error).
procedure TSQLFrm.SelectTestClick(Sender: TObject);
var
  Passed, Failed: integer;

  //Run one statement. Returns the result, or nil if it failed.
  //Caller releases the result.
  function RunSql(const SQL: string): TSqlVal;
  var
    SQLAPI: TMemAPISQL;
    InLines: TStringList;
    OutS: TStrings;
    i: integer;
  begin
    OutS := nil;
    InLines := TStringList.Create;
    try
      InLines.Text := SQL;
      SQLAPI := FSession.GetSQLAPI;
      try
        result := SQLAPI.ExecSQL(InLines, OutS, false);
      finally
        SQLAPI.Free;
      end;
      //Parser / evaluator messages, if any.
      if Assigned(OutS) then
        for i := 0 to Pred(OutS.Count) do
          if Trim(OutS[i]) <> '' then
            ResMemo.Lines.Add('    | ' + OutS[i]);
    finally
      OutS.Free;
      InLines.Free;
    end;
  end;

  procedure Query(const SQL: string; ExpRows: integer; ExpCols: integer = -1);
  var
    V: TSqlVal;
    R: TSqlRelation;
    S: string;
    i: integer;
    OK: boolean;
  begin
    ResMemo.Lines.Add('  ' + SQL);
    V := RunSql(SQL);
    try
      if not Assigned(V) then
      begin
        LogTimeIncr('  FAILED: no result (expected ' + IntToStr(ExpRows) + ' rows).');
        Inc(Failed);
        exit;
      end;
      if V.ValType <> sgtRelation then
      begin
        LogTimeIncr('  FAILED: result is not a relation.');
        Inc(Failed);
        exit;
      end;
      R := TSqlVal.VToR(V);
      S := '';
      for i := 0 to Pred(R.ColCount) do
      begin
        if i > 0 then
          S := S + ', ';
        S := S + R.Columns[i].Name;
      end;
      OK := (R.RowCount = ExpRows) and ((ExpCols < 0) or (R.ColCount = ExpCols));
      if OK then
      begin
        LogTimeIncr('  OK: ' + IntToStr(R.RowCount) + ' rows (' + S + ')');
        Inc(Passed);
      end
      else
      begin
        S := '  FAILED: got ' + IntToStr(R.RowCount) + ' rows, '
          + IntToStr(R.ColCount) + ' cols (' + S + '); expected '
          + IntToStr(ExpRows) + ' rows';
        if ExpCols >= 0 then
          S := S + ', ' + IntToStr(ExpCols) + ' cols';
        LogTimeIncr(S);
        Inc(Failed);
      end;
    finally
      if Assigned(V) then
        V.Release;
    end;
    Application.ProcessMessages;
  end;

  procedure QueryErr(const SQL: string; const Why: string);
  var
    V: TSqlVal;
  begin
    ResMemo.Lines.Add('  ' + SQL);
    V := RunSql(SQL);
    if Assigned(V) then
    begin
      V.Release;
      LogTimeIncr('  FAILED: succeeded, but should be rejected: ' + Why);
      Inc(Failed);
    end
    else
    begin
      LogTimeIncr('  OK (rejected as expected): ' + Why);
      Inc(Passed);
    end;
    Application.ProcessMessages;
  end;

begin
  Passed := 0;
  Failed := 0;
  FTimeStamp := Now;
  LogTimeIncr('SELECT tests starting.');
  RestartDB(true, false);
  DropTestEntities;
  try
    RunTx('SELECT: create tables', txOK,
      procedure(DB: TMemAPIDatabase)
      var
        TM: TMemAPITableMetadata;
      begin
        DB.CreateTable('SQLN_DEPT');
        TM := ApiMeta(DB, 'SQLN_DEPT');
        try
          TM.CreateField('DEPTID', ftInteger);
          TM.CreateField('DNAME', ftUnicodeString);
          TM.CreateIndex('DEPTIDX', 'DEPTID', [iaUnique, iaNotNull]);
        finally
          TM.Free;
        end;

        DB.CreateTable('SQLN_EMP');
        TM := ApiMeta(DB, 'SQLN_EMP');
        try
          TM.CreateField('EMPID', ftInteger);
          TM.CreateField('ENAME', ftUnicodeString);
          TM.CreateField('DEPTID', ftInteger);
          TM.CreateField('SALARY', ftInteger);
          TM.CreateField('MGRID', ftInteger);
          TM.CreateIndex('EMPIDX', 'EMPID', [iaUnique, iaNotNull]);
        finally
          TM.Free;
        end;
      end);

    RunTx('SELECT: populate tables', txOK,
      procedure(DB: TMemAPIDatabase)
      var
        T: TMemAPITableData;
      begin
        T := ApiData(DB, 'SQLN_DEPT');
        try
          AppendRow(T, ['DEPTID', 'DNAME'], [IntRec(10), StrRec('Sales')]);
          AppendRow(T, ['DEPTID', 'DNAME'], [IntRec(20), StrRec('Eng')]);
          AppendRow(T, ['DEPTID', 'DNAME'], [IntRec(30), StrRec('Admin')]);
        finally
          T.Free;
        end;

        T := ApiData(DB, 'SQLN_EMP');
        try
          AppendRow(T, ['EMPID', 'ENAME', 'DEPTID', 'SALARY', 'MGRID'],
            [IntRec(1), StrRec('Alice'), IntRec(10), IntRec(50000), NullRec(ftInteger)]);
          AppendRow(T, ['EMPID', 'ENAME', 'DEPTID', 'SALARY', 'MGRID'],
            [IntRec(2), StrRec('Bob'), IntRec(10), IntRec(40000), IntRec(1)]);
          AppendRow(T, ['EMPID', 'ENAME', 'DEPTID', 'SALARY', 'MGRID'],
            [IntRec(3), StrRec('Carol'), IntRec(20), IntRec(60000), NullRec(ftInteger)]);
          AppendRow(T, ['EMPID', 'ENAME', 'DEPTID', 'SALARY', 'MGRID'],
            [IntRec(4), StrRec('Dave'), IntRec(20), NullRec(ftInteger), IntRec(3)]);
          AppendRow(T, ['EMPID', 'ENAME', 'DEPTID', 'SALARY', 'MGRID'],
            [IntRec(5), StrRec('Eve'), NullRec(ftInteger), IntRec(30000), IntRec(1)]);
        finally
          T.Free;
        end;
      end);

    //----------------------------------------------------------------------
    //Active: single table, no predicate / always true predicate.
    //----------------------------------------------------------------------
    LogTimeIncr('--- Single table, trivial predicates ---');
    Query('SELECT * FROM SQLN_EMP', 5, 5);
    Query('SELECT * FROM SQLN_EMP WHERE 1 = 1', 5, 5);
    Query('SELECT * FROM SQLN_DEPT WHERE 1 = 1', 3, 2);

    //----------------------------------------------------------------------
    //Not yet: uncomment as the engine gets there.
    //Expected row counts are worked out from the data above.
    //----------------------------------------------------------------------

    (*
    LogTimeIncr('--- Always false, select lists, names ---');
    Query('SELECT * FROM SQLN_EMP WHERE 1 = 0', 0, 5);
    Query('SELECT ENAME, SALARY FROM SQLN_EMP', 5, 2);
    Query('SELECT ENAME AS N, SALARY * 2 AS S2 FROM SQLN_EMP', 5, 2);
    Query('SELECT SQLN_EMP.ENAME FROM SQLN_EMP WHERE SQLN_EMP.DEPTID = 10', 2, 1);
    Query('SELECT E.ENAME FROM SQLN_EMP AS E WHERE E.DEPTID = 10', 2, 1);
    Query('SELECT E.ENAME FROM SQLN_EMP E WHERE DEPTID = 10', 2, 1);     //AS omitted, unqualified
    Query('SELECT E.* FROM SQLN_EMP E', 5, 5);
    Query('SELECT DISTINCT DEPTID FROM SQLN_EMP', 3, 1);                 //10, 20, NULL
    *)

    (*
    LogTimeIncr('--- Comparisons and NULLs (three valued logic) ---');
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > 45000', 2, 1);       //Alice, Carol; Dave unknown
    Query('SELECT ENAME FROM SQLN_EMP WHERE NOT (SALARY > 45000)', 2, 1); //Bob, Eve; Dave still unknown
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY = NULL', 0, 1);        //Always unknown
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY IS NULL', 1, 1);       //Dave
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY IS NOT NULL', 4, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE (SALARY > 45000) IS UNKNOWN', 1, 1);   //Dave
    Query('SELECT ENAME FROM SQLN_EMP WHERE (SALARY > 45000) IS NOT FALSE', 3, 1); //Alice, Carol, Dave
    Query('SELECT ENAME FROM SQLN_EMP WHERE DEPTID = 10 OR SALARY > 55000', 3, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE DEPTID = 20 AND SALARY > 0', 1, 1);    //Carol; Dave unknown
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > 0 OR DEPTID = 20', 5, 1);     //Dave: unknown OR true
    *)

    (*
    LogTimeIncr('--- Other predicates ---');
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY BETWEEN 35000 AND 55000', 2, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY NOT BETWEEN 35000 AND 55000', 2, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE DEPTID IN (10, 30)', 2, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE DEPTID NOT IN (10, 30)', 2, 1);        //Carol, Dave; Eve unknown
    Query('SELECT ENAME FROM SQLN_EMP WHERE DEPTID NOT IN (10, NULL)', 0, 1);      //Never true
    Query('SELECT ENAME FROM SQLN_EMP WHERE ENAME LIKE ''C%''', 1, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE ENAME LIKE ''_o%''', 1, 1);            //Bob
    Query('SELECT ENAME FROM SQLN_EMP WHERE CASE WHEN SALARY > 45000 THEN 1 ELSE 0 END = 1', 2, 1);
    Query('SELECT ENAME FROM SQLN_EMP WHERE COALESCE(SALARY, 0) < 35000', 2, 1);   //Dave, Eve
    *)

    (*
    LogTimeIncr('--- Row value constructors ---');
    Query('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) = (10, 40000)', 1, 1);  //Bob
    Query('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) <> (10, 40000)', 4, 1);
      //Not Bob. Dave (20, NULL) and Eve (NULL, 30000) are TRUE: one unequal
      //pair is enough, despite the NULL in the other.
    Query('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) < (20, 0)', 2, 1);    //Alice, Bob; Dave, Eve unknown
    Query('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) IS NULL', 0, 1);      //No row is all NULL
    Query('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) = '
      + '(SELECT DEPTID, SALARY FROM SQLN_EMP WHERE EMPID = 3)', 1, 1);            //Carol
    *)

    (*
    LogTimeIncr('--- Joins ---');
    Query('SELECT * FROM SQLN_EMP, SQLN_DEPT', 15, 7);                             //Cross product
    Query('SELECT E.ENAME, D.DNAME FROM SQLN_EMP E, SQLN_DEPT D WHERE E.DEPTID = D.DEPTID', 4, 2);
    Query('SELECT * FROM SQLN_EMP CROSS JOIN SQLN_DEPT', 15, 7);
    Query('SELECT * FROM SQLN_EMP E JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID', 4, 7);
    Query('SELECT * FROM SQLN_EMP JOIN SQLN_DEPT USING (DEPTID)', 4, 6);          //DEPTID once, first
    Query('SELECT * FROM SQLN_EMP NATURAL JOIN SQLN_DEPT', 4, 6);
    Query('SELECT DEPTID FROM SQLN_EMP NATURAL JOIN SQLN_DEPT', 4, 1);            //Merged: not ambiguous
    Query('SELECT * FROM SQLN_EMP E LEFT JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID', 5, 7);  //+ Eve
    Query('SELECT * FROM SQLN_EMP E RIGHT JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID', 5, 7); //+ Admin
    Query('SELECT * FROM SQLN_EMP E FULL JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID', 6, 7);  //+ both
    Query('SELECT E.ENAME FROM SQLN_EMP E LEFT JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID '
      + 'WHERE D.DEPTID IS NULL', 1, 1);                                           //Eve
    Query('SELECT E.ENAME, M.ENAME FROM SQLN_EMP E, SQLN_EMP M WHERE E.MGRID = M.EMPID', 3, 2);  //Self join
    Query('SELECT * FROM (SQLN_EMP E JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID)', 4, 7);  //Brackets, no scope
    Query('SELECT E.ENAME FROM (SQLN_EMP E JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID) '
      + 'WHERE D.DNAME = ''Eng''', 2, 1);                                          //E, D still visible
    *)

    (*
    LogTimeIncr('--- Subqueries ---');
    Query('SELECT ENAME FROM SQLN_EMP WHERE DEPTID IN '
      + '(SELECT DEPTID FROM SQLN_DEPT WHERE DNAME = ''Sales'')', 2, 1);
    Query('SELECT D.DNAME FROM SQLN_DEPT D WHERE EXISTS '
      + '(SELECT * FROM SQLN_EMP E WHERE E.DEPTID = D.DEPTID)', 2, 1);             //Correlated
    Query('SELECT D.DNAME FROM SQLN_DEPT D WHERE NOT EXISTS '
      + '(SELECT * FROM SQLN_EMP E WHERE E.DEPTID = D.DEPTID)', 1, 1);             //Admin
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > ALL '
      + '(SELECT SALARY FROM SQLN_EMP WHERE DEPTID = 10)', 1, 1);                  //Carol
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > ANY '
      + '(SELECT SALARY FROM SQLN_EMP WHERE DEPTID = 10)', 2, 1);                  //Alice, Carol
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > SOME '
      + '(SELECT SALARY FROM SQLN_EMP WHERE DEPTID = 99)', 0, 1);                  //Empty set: false
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > ALL '
      + '(SELECT SALARY FROM SQLN_EMP WHERE DEPTID = 99)', 5, 1);                  //Empty set: true, even for Dave's NULL
    Query('SELECT ENAME FROM SQLN_EMP WHERE SALARY > '
      + '(SELECT AVG(SALARY) FROM SQLN_EMP)', 2, 1);                               //Avg 45000
    Query('SELECT ENAME FROM SQLN_EMP E WHERE SALARY >= '
      + '(SELECT MAX(SALARY) FROM SQLN_EMP E2 WHERE E2.DEPTID = E.DEPTID)', 2, 1); //Alice, Carol
    Query('SELECT ENAME FROM SQLN_EMP WHERE EMPID IN '
      + '(SELECT EMPID FROM SQLN_DEPT)', 5, 1);   //Legal! EMPID binds to the OUTER table
    *)

    (*
    LogTimeIncr('--- Derived tables, explicit tables ---');
    Query('SELECT X.ENAME FROM (SELECT ENAME, SALARY FROM SQLN_EMP WHERE SALARY > 35000) AS X', 3, 1);
    Query('SELECT X.N FROM (SELECT ENAME FROM SQLN_EMP) AS X (N)', 5, 1);         //Derived column list
    Query('SELECT * FROM (TABLE SQLN_DEPT) AS X', 3, 2);
    Query('SELECT * FROM (((TABLE SQLN_DEPT))) AS X', 3, 2);                      //Redundant parens
    Query('SELECT X.ENAME FROM (SQLN_EMP E JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID) AS X', 4, 1);
    Query('TABLE SQLN_DEPT', 3, 2);
    Query('SQLN_EMP NATURAL JOIN SQLN_DEPT', 4, 6);                               //SQL-92: join as query
    *)

    (*
    LogTimeIncr('--- Set operators ---');
    Query('SELECT DEPTID FROM SQLN_EMP UNION SELECT DEPTID FROM SQLN_DEPT', 4, 1);      //10,20,30,NULL
    Query('SELECT DEPTID FROM SQLN_EMP UNION ALL SELECT DEPTID FROM SQLN_DEPT', 8, 1);
    Query('SELECT DEPTID FROM SQLN_DEPT EXCEPT SELECT DEPTID FROM SQLN_EMP', 1, 1);     //30
    Query('SELECT DEPTID FROM SQLN_DEPT INTERSECT SELECT DEPTID FROM SQLN_EMP', 2, 1);  //10, 20
    *)

    {
    LogTimeIncr('--- Grouping ---');
    Query('SELECT COUNT(*), COUNT(SALARY), SUM(SALARY), MIN(SALARY), MAX(SALARY) FROM SQLN_EMP', 1, 5);
    Query('SELECT DEPTID, COUNT(*) FROM SQLN_EMP GROUP BY DEPTID', 3, 2);         //NULLs form one group
    Query('SELECT DEPTID, COUNT(*) FROM SQLN_EMP GROUP BY DEPTID HAVING COUNT(*) > 1', 2, 2);
    Query('SELECT DEPTID, AVG(SALARY) FROM SQLN_EMP GROUP BY DEPTID HAVING AVG(SALARY) > 50000', 1, 2); //20: Dave ignored
    Query('SELECT COUNT(*) FROM SQLN_EMP HAVING COUNT(*) > 100', 0, 1);           //Whole table is one group
    Query('SELECT COUNT(*) FROM SQLN_EMP WHERE 1 = 0', 1, 1);                     //One row: 0
    Query('SELECT DEPTID FROM SQLN_EMP WHERE 1 = 0 GROUP BY DEPTID', 0, 1);       //No groups: no rows
    }

    {
    LogTimeIncr('--- Should be rejected ---');
    QueryErr('SELECT DEPTID FROM SQLN_EMP E, SQLN_DEPT D', 'ambiguous column');
    QueryErr('SELECT DEPTID FROM SQLN_EMP E JOIN SQLN_DEPT D ON E.DEPTID = D.DEPTID', 'ambiguous column (ON does not merge)');
    QueryErr('SELECT NOSUCH FROM SQLN_EMP', 'unknown column');
    QueryErr('SELECT * FROM NOSUCHTABLE', 'unknown table');
    QueryErr('SELECT SQLN_EMP.ENAME FROM SQLN_EMP AS E', 'table name hidden by correlation name');
    QueryErr('SELECT * FROM SQLN_EMP E, SQLN_DEPT E', 'duplicate exposed name');
    QueryErr('SELECT * FROM SQLN_EMP, SQLN_EMP', 'duplicate exposed name (self join needs aliases)');
    QueryErr('SELECT * FROM (SELECT * FROM SQLN_EMP)', 'derived table without correlation name');
    QueryErr('SELECT X.ENAME FROM (SELECT ENAME FROM SQLN_EMP) AS X (A, B)', 'derived column list count mismatch');
    QueryErr('SELECT ENAME FROM SQLN_EMP WHERE COUNT(*) > 1', 'set function in WHERE');
    QueryErr('SELECT ENAME, COUNT(*) FROM SQLN_EMP GROUP BY DEPTID', 'ENAME is not a grouping column');
    QueryErr('SELECT DEPTID FROM SQLN_EMP GROUP BY DEPTID HAVING SALARY > 0', 'SALARY not grouped in HAVING');
    QueryErr('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) = (10)', 'row degree mismatch');
    QueryErr('SELECT ENAME FROM SQLN_EMP WHERE (DEPTID, SALARY) IN ((10, 1), (20, 2))', 'row value list in IN is not SQL-92');
    QueryErr('SELECT ENAME FROM SQLN_EMP WHERE SALARY = (SELECT SALARY FROM SQLN_EMP)', 'scalar subquery returns several rows');
    QueryErr('SELECT * FROM SQLN_EMP E WHERE EXISTS (SELECT * FROM E)',
      'inner E is a catalog table name, not the outer correlation');
    QueryErr('SELECT * FROM SQLN_EMP E JOIN SQLN_DEPT D', 'non-NATURAL join needs ON / USING');
    QueryErr('SELECT * FROM SQLN_EMP NATURAL JOIN SQLN_DEPT USING (DEPTID)', 'NATURAL join with USING');
    QueryErr('SELECT * FROM SQLN_EMP JOIN SQLN_DEPT USING (NOSUCH)', 'USING column not in both tables');
    }

  finally
    LogTimeIncr('SELECT tests: ' + IntToStr(Passed) + ' passed, ' + IntToStr(Failed) + ' failed.');
    try
      DropTestEntities;
    except
      on E: Exception do
        LogTimeIncr('Could not drop SELECT test tables: ' + E.Message);
    end;
  end;
end;

procedure TSQLFrm.SQLNullCompatClick(Sender: TObject);
begin
  FTimeStamp := Now;
  LogTimeIncr('SQL NULL / compatibility tests starting.');
  try
    RestartDB(true, false);
    DropTestEntities;

    TestNullCompatLoading;
    TestNullInIndices;
    TestNullInFKs;
    TestRevertOldModeCase;

    DropTestEntities;
    LogTimeIncr('All SQL NULL / compatibility tests passed.');
  finally
    //Leave the DB as FormShow opened it: SQL NULL mode.
    //Don't let a failure here hide the original test failure.
    try
      if Assigned(FDB) then
        RestartDB(true, false);
    except
      on E: Exception do
        LogTimeIncr('Could not restart DB in SQL NULL mode: ' + E.Message);
    end;
  end;
end;

end.
