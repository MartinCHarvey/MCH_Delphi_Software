unit MemDB2TestForm;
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
  System.Variants, System.Generics.Collections, FMX.Types, FMX.Controls, FMX.Forms, FMX.Dialogs,
  FMX.StdCtrls, MemDB2, MemDB2Misc, FMX.Layouts, FMX.Memo, FMX.ListBox,
  FMX.Memo.Types, FMX.ScrollBox, FMX.Controls.Presentation;

type
  TMainForm = class(TForm)
    BasicTestBtn: TButton;
    Reset: TButton;
    IndexTest: TButton;
    ResMemo: TMemo;
    IndexTest2: TButton;
    FKTest: TButton;
    CheckpointBtn: TButton;
    SmallTrans: TButton;
    FindEdgeTest: TButton;
    MFIndexTest: TButton;
    MFFKeyTest: TButton;
    BigTable: TButton;
    BigTblMod: TButton;
    TstBlobs: TButton;
    MultiTrans: TButton;
    LeakTrans: TButton;
    RModeCombo: TComboBox;
    WModeCombo: TComboBox;
    IsoCombo: TComboBox;
    Label1: TLabel;
    Label2: TLabel;
    Label3: TLabel;
    OOMemory: TButton;
    TblModMulti: TButton;
    ConcurrencyBtn: TButton;
    DbgLabel: TLabel;
    SqlTestBtn: TButton;
    procedure BasicTestBtnClick(Sender: TObject);
    procedure ResetClick(Sender: TObject);
    procedure IndexTestClick(Sender: TObject);
    procedure IndexTest2Click(Sender: TObject);
    procedure CheckpointBtnClick(Sender: TObject);
    procedure FKTestClick(Sender: TObject);
    procedure SmallTransClick(Sender: TObject);
    procedure FindEdgeTestClick(Sender: TObject);
    procedure MFIndexTestClick(Sender: TObject);
    procedure MFFKeyTestClick(Sender: TObject);
    procedure FormCreate(Sender: TObject);
    procedure BigTableClick(Sender: TObject);
    procedure BigTblModClick(Sender: TObject);
    procedure TstBlobsClick(Sender: TObject);
    procedure MultiTransClick(Sender: TObject);
    procedure LeakTransClick(Sender: TObject);
    procedure RModeComboChange(Sender: TObject);
    procedure WModeComboChange(Sender: TObject);
    procedure IsoComboChange(Sender: TObject);
    procedure OOMemoryClick(Sender: TObject);
    procedure TblModMultiClick(Sender: TObject);
    procedure ConcurrencyBtnClick(Sender: TObject);
    procedure FormDestroy(Sender: TObject);
    procedure SqlTestBtnClick(Sender: TObject);
  private
    { Private declarations }
    FDB: TMemDB;
    FSession: TMemDBSession;

    FTimeStamp: TDateTime;
    RMode: TMDBAccessMode;
    WMode: TMDBAccessMode;
    Iso: TMDBIsolationLevel;
    //Per-click test result reporting. Every test button's OnClick is routed
    //through RunTestClick, which logs a final PASSED / FAILED line.
    FFailCount: integer;
    FSkipCount: integer;
    FTestClicks: TDictionary<TObject, TNotifyEvent>;
    procedure LogTimeIncr(S: string);
    procedure LogFail(S: string);
    procedure LogSkip(S: string);
    procedure WrapTestButtons;
    procedure RunTestClick(Sender: TObject);
    procedure BigTblModFast;
    procedure BigTblModSlow;
    procedure FKTestBase(Sender: TObject);
    procedure FKTestSameTable(Sender: TObject);
    procedure MultiRRTrans(Sender: TObject);
    procedure BasicTraversal(Sender: TObject);
    procedure DropBigFKeys;
    procedure AddBigFKeys;
    procedure SynchronousCheckpoint;
    procedure AsynchronousCheckpoint;
  public
    { Public declarations }
  end;

var
  DB_LOCATION: string;

var
  MainForm: TMainForm;
  DBStartTime: TDateTime;

implementation

{$R *.fmx}

uses
  IOUtils, MemDB2API, Math, MemDB2Buffered, LockAbstractions, SQLForm,
  MemDB2TestMisc;

const
  LIMIT = 1000;
  TRANS_LIMIT = 65535;
  BIG_ROWS = 128 * 1024;
  BIG_NTABLES = 5;
  BIG_NINDEXES = 5;
  BLOB_SIZE = 1024;
  THREADS_CONCURRENT = 64;

type
  EMemDBTestException = class(EMemDBException);

var
  LIMIT_CUBEROOT: integer;

function TestGuidFromInt(i: integer): TGUID;
var
  j: integer;
begin
  result.D1 := Cardinal(i);
  result.D2 := Word(i);
  result.D3 := result.D2;
  for j := 0 to 7 do
    result.D4[j] := Byte(i);
end;

procedure TMainForm.LeakTransClick(Sender: TObject);

const
  MAX_ZOMBIES = 9;

  procedure LogTestName(TestNum: integer);
  begin
    case TestNum of
      1: LogTimeIncr('Test with zombie: Basic test');
      2: LogTimeIncr('Test with zombie: Index test');
      3: LogTimeIncr('Test with zombie: Index test 2');
      4: LogTimeIncr('Test with zombie: FKey test');
      5: LogTimeIncr('Test with zombie: Small Trans test');
      6: LogTimeIncr('Test with zombie: Edge test');
      7: LogTimeIncr('Test with zombie: MF Indexes');
      8: LogTimeIncr('Test with zombie: MF FKeys');
      9: LogTimeIncr('Test with zombie: Blobs');
    else
      Assert(false);
    end;
  end;

  procedure DoZombie(TestNum: integer);
  begin
    case TestNum of
      1: BasicTestBtnClick(Sender);
      2: IndexTestClick(Sender);
      3: IndexTest2Click(Sender);
      4: FKTestClick(Sender);
      5: SmallTransClick(Sender);
      6: FindEdgeTestClick(Sender);
      7: MFIndexTestClick(Sender);
      8: MFFKeyTestClick(Sender);
      9: TstBlobsClick(Sender);
    else
      Assert(False);
    end;
  end;

  procedure ReloadDB(Hard: boolean);
  var
    StartOpts: TMemDBStartOptions;
  begin
    if not Hard then
    begin
      FSession.Free;
      FSession := nil;
      LogTimeIncr('Zombie Session closed (relatively nice way)...');
      FDB.StopDB;
      LogTimeIncr('Zombie DB stopped...');
    end
    else
    begin
      FDB.StopDB(true);
      LogTimeIncr('Sessions/Txions/Zombie DB force closed the brutal way...');
    end;
    StartOpts := DefaultStartupOpts;
    StartOpts.RootLocation := DB_LOCATION;
    FDB.InitDB(StartOpts);
    LogTimeIncr('DB started...');
    FSession := FDB.StartSession;
    LogTimeIncr('Session running.');
  end;

var
  MaxTest: integer;
  TestNum: integer;
  Tr: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TDat: TMemAPiTableData;
  HardClose: boolean;

begin
  if (RMode <> amReadRWShare) or (WMode <> amWriteRWShare) then
    LogSkip('Need both modes to be RWShare. Done nothing.')
  else
  begin
    RModeCombo.Enabled := false;
    WModeCombo.Enabled := false;
    for HardClose := False to True do
    begin
      for MaxTest := 0 to MAX_ZOMBIES do
      begin
        LogtimeIncr('Zombie test, iteration: ' +IntToStr(MaxTest));
        ResetClick(Sender);
        FSession.StartTransaction(RMode, amLazyWrite, Iso);
        if MaxTest > 0 then
        begin
          for TestNum := 1 to MaxTest do
          begin
            LogTestName(TestNum);
            DoZombie(TestNum);
            LogtimeIncr('Zombie test, leak transaction iteration: ' +IntToStr(MaxTest)
              + ' test number: ' +IntToStr(TestNum));
            //Leak both a transaction, and a bunch of API abjects.
            Tr := FSession.StartTransaction(RMode, amLazyWrite, Iso);
            DBAPI := TR.GetAPI;
            TDat := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          end;
        end;
        LogtimeIncr('Zombie test, reload: ' +IntToStr(MaxTest));
        Application.ProcessMessages;
        ReloadDB(HardClose);
      end;
    end;
  end;
end;

procedure TMainForm.LogTimeIncr(S: string);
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

//Log a test failure that is reported without raising an exception.
procedure TMainForm.LogFail(S: string);
begin
  Inc(FFailCount);
  LogTimeIncr(S);
end;

//Log a test (or whole button) that was not run, e.g. wrong mode or LIMIT.
procedure TMainForm.LogSkip(S: string);
begin
  Inc(FSkipCount);
  LogTimeIncr(S);
end;

procedure TMainForm.WrapTestButtons;
var
  i: integer;
  Btn: TButton;
begin
  FTestClicks := TDictionary<TObject, TNotifyEvent>.Create;
  for i := 0 to Pred(ComponentCount) do
  begin
    if Components[i] is TButton then
    begin
      Btn := TButton(Components[i]);
      //The SQL form reports its own results.
      if Assigned(Btn.OnClick) and (Btn <> SqlTestBtn) then
      begin
        FTestClicks.Add(Btn, Btn.OnClick);
        Btn.OnClick := RunTestClick;
      end;
    end;
  end;
end;

procedure TMainForm.RunTestClick(Sender: TObject);
var
  Handler: TNotifyEvent;
  TestName: string;
begin
  if not FTestClicks.TryGetValue(Sender, Handler) then
    exit;
  TestName := (Sender as TButton).Text;
  FFailCount := 0;
  FSkipCount := 0;
  try
    Handler(Sender);
  except
    on E: Exception do
    begin
      LogTimeIncr('=== ' + TestName + ': FAILED (exception ' + E.ClassName + ': ' + E.Message + ')');
      raise;
    end;
  end;
  if FFailCount > 0 then
    LogTimeIncr('=== ' + TestName + ': FAILED (' + IntToStr(FFailCount) + ' failure(s) logged above)')
  else if FSkipCount > 0 then
    LogTimeIncr('=== ' + TestName + ': INCOMPLETE, no failures, but '
      + IntToStr(FSkipCount) + ' test(s) not run (see above)')
  else
    LogTimeIncr('=== ' + TestName + ': all tests passed');
end;

procedure TMainForm.BasicTestBtnClick(Sender: TObject);
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableMeta: TMemAPITableMetadata;
  TableData: TMemAPITableData;
  Data: TMemDbFieldDataRec;
  DirectionUp: boolean;
  FieldIncrement: integer;
  DataI64: Int64;
  NavOK: boolean;
  i,j,k: integer;
  LF, LN: TMemApiPosition;
begin
  ClearUninitRec(Data);
  ResetClick(Sender);
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata)
        as TMemAPITableMetadata;
      if not Assigned(TableMeta) then
      begin
        LogTimeIncr('Creating: Test table');
        DBAPI.CreateTable('Test table');
        TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata)
          as TMemAPITableMetadata;
        try
          TableMeta.CreateField('Int', ftInteger);
          TableMeta.CreateField('U64', ftUint64);
          TableMeta.CreateField('String', ftUnicodeString);
          TableMeta.CreateField('Double', ftDouble);
          TableMeta.CreateField('Guid', ftGuid);
        finally
          TableMeta.Free;
        end;
        DBAPI.Free;
        Trans.CommitAndFree;
        LogTimeIncr('Table create OK');

        { Do not do this at snapshot or higher, depends on intrinsic row order }
        Trans := FSession.StartTransaction(WMode, amLazyWrite, ilReadRepeatable);
        DBAPI := Trans.GetAPI;
        Assert(Assigned(DBAPI));
        TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
        try
          for i := 1 to LIMIT do
          begin
            // Whilst we have no keys or indices.
            TableData.Append;
            // Test Field setting.
            Data.FieldType := ftInteger;
            Data.i32Val := i;
            TableData.WriteField('Int', Data);
            Data.FieldType := ftUint64;
            Data.u64Val := i;
            TableData.WriteField('U64', Data);
            Data.FieldType := ftUnicodeString;
            Data.sVal := IntToStr(i);
            TableData.WriteField('String', Data);
            Data.FieldType := ftDouble;
            Data.dVal := i;
            TableData.WriteField('Double', Data);
            Data.FieldType := ftGuid;
            Data.gVal := TestGuidFromInt(i);
            TableData.WriteField('Guid', Data);
            TableData.Post;
          end;

          // 3) Test row navigation by indernal index and field modification.
          k := 0;
          for DirectionUp := High(boolean) downto Low(boolean) do
          begin
            if DirectionUp then
            begin
              FieldIncrement := 1;
              LF := ptFirst;
              LN := ptNext;
              i := 0;
            end
            else
            begin
              FieldIncrement := -1;
              LF := ptLast;
              LN := ptPrevious;
              i := LIMIT;
            end;

            NavOK := TableData.Locate(LF, '');
            while NavOK do
            begin
              if DirectionUp then
                Inc(i);
              TableData.ReadField('Int', Data);
              Assert(Data.i32Val = i + k);
              Data.i32Val := Data.i32Val + FieldIncrement;
              TableData.WriteField('Int', Data);

              TableData.ReadField('U64', Data);
              //Do the arithmetic signed, and no don't range check the
              //type conversion or sign extension.
              DataI64 := Int64(Data.u64Val);
              Assert(DataI64 = Int64(i) + Int64(k));
              DataI64 := DataI64 + FieldIncrement;
              Data.u64Val := UInt64(DataI64);
              TableData.WriteField('U64', Data);

              TableData.ReadField('String', Data);
              j := StrToInt(Data.sVal);
              Assert(j = i + k);
              Data.sVal := IntToStr(j + FieldIncrement);
              TableData.WriteField('String', Data);

              TableData.ReadField('Double', Data);
              Assert(Trunc(Data.dVal) = i + k);
              Data.dVal := Data.dVal + FieldIncrement;
              TableData.WriteField('Double', Data);

              TableData.ReadField('Guid', Data);
              j := Integer(Data.gVal.D1);
              Assert(j = i + k);
              Inc(j, FieldIncrement);
              Data.gVal := TestGuidFromInt(j);
              TableData.WriteField('Guid', Data);
              TableData.Post;
              NavOK := TableData.Locate(LN, '');
              if not DirectionUp then
                Dec(i);
            end;
            Inc(k, FieldIncrement);
            if DirectionUp then
              Assert(i = LIMIT)
            else
              Assert(i = 0);
          end;

          //OK, now delete alternate rows, and check cursor nav as expected.
          //Check Autoincrement.
          NavOK := TableData.Locate(ptFirst, '');
          i := 0;
          while NavOK do
          begin
            Inc(i);
            if (i mod 2) = 0 then
            begin
              TableData.Delete(true);
              NavOK := TableData.RowSelected;
            end
            else
              NavOK := TableData.Locate(ptNext, '');
          end;

          NavOK := TableData.Locate(ptFirst, '');
          i := 1;
          while NavOK do
          begin
            TableData.ReadField('Int', Data);
            Assert(Data.i32Val = i);
            NavOK := TableData.Locate(ptNext, '');
            Inc(i, 2);
          end;

        finally
          TableData.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Table add/delete/navigate OK');

    //OK, now check rows as expected in separate transaction.
    //Lower isolation (not snapshot) to get rows in expected native order.
    Trans := FSession.StartTransaction(RMode, amLazyWrite, ilReadRepeatable);
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        NavOK := TableData.Locate(ptFirst, '');
        i := 1;
        while NavOK do
        begin
          TableData.ReadField('Int', Data);
          Assert(Data.i32Val = i);
          NavOK := TableData.Locate(ptNext, '');
          Inc(i, 2);
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Table recheck rows OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Table add data failed: ' + E.Message);
      raise;
    end;
  end;
end;

procedure TMainForm.BigTableClick(Sender: TObject);
var
  TabI: integer;
  FieldIndexI: integer;
  RowI: integer;
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TMetAPI: TMemAPITableMetadata;
  TDatAPI: TMemAPITableData;
  FKAPI: TMemAPIForeignKey;
  Data: TMemDBFieldDataRec;
  Start, ElTotal: double;
begin
  ClearUninitRec(Data);
  ResetClick(Sender);
  Start := Now;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        DBAPI.CreateTable('BIGTABLE_'+InttoStr(TabI));
        TMetAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+InttoStr(TabI), APITableMetadata) as TMemAPITableMetadata;
        try
          for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
          begin
            TMetAPI.CreateField('FIELD_'+InttoStr(FieldIndexI), ftInteger);
          end;
        finally
          TMetAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big tables setup failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table structure setup OK.');
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TDatAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableData) as TMemAPITableData;
        try
          for RowI := 0 to Pred(BIG_ROWS) do
          begin
            TDatAPI.Append;
            for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
            begin
              Data.FieldType := ftInteger;
              Data.i32Val := RowI;
              TDatAPI.WriteField('FIELD_'+InttoStr(FieldIndexI), Data);
            end;
            TDatAPI.Post;
          end;
        finally
          TDatAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big tables fill failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big tables filled OK.');
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TMetAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableMetadata) as TMemAPITableMetadata;
        try
          for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
          begin
            TMetAPI.CreateIndex('INDEX_'+IntToStr(FieldIndexI), 'FIELD_'+InttoStr(FieldIndexI), [iaUnique]);
          end;
        finally
          TMetAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big tables indexing failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table indexes added OK.');
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        if (TabI > 0) then
        begin
          DBAPI.CreateForeignKey('BIGFK_'+InttoStr(TabI));
          FKAPI := DBAPI.GetAPIObjectFromEntity('BIGFK_'+InttoStr(TabI), APIForeignKey) as TMemAPIForeignKey;
          try
            for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
            begin
              FKAPI.SetReferencingChild('BIGTABLE_'+IntToStr(TabI), 'INDEX_'+IntToStr(FieldIndexI));
              FKAPI.SetReferencedParent('BIGTABLE_'+IntToStr(TabI-1), 'INDEX_'+IntToStr(FieldIndexI));
            end;
          finally
              FKAPI.Free;
          end;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big tables foreign keys failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table FKeys added OK.');
  ElTotal := Now - Start;
  LogTimeIncr('Total time: ' + ElapsedToTimeStr(ElTotal));
end;

procedure TMainForm.DropBigFKeys;
var
  Trans: TMemDbTransaction;
  DBAPI: TMemAPIDatabase;
  TabI: integer;
begin
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        if (TabI > 0) then
          DBAPI.DeleteTableOrKey('BIGFK_'+InttoStr(TabI));
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big table drop FKs failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table dropped FKs OK.');
end;

procedure TMainForm.AddBigFKeys;
var
  Trans: TMemDbTransaction;
  DBAPI: TMemAPIDatabase;
  TabI: integer;
  FKAPI: TMemAPIForeignKey;
  FieldIndexI: integer;
begin
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        if (TabI > 0) then
        begin
          DBAPI.CreateForeignKey('BIGFK_'+InttoStr(TabI));
          FKAPI := DBAPI.GetAPIObjectFromEntity('BIGFK_'+InttoStr(TabI), APIForeignKey) as TMemAPIForeignKey;
          try
            for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
            begin
              FKAPI.SetReferencingChild('BIGTABLE_'+IntToStr(TabI), 'INDEX_'+IntToStr(FieldIndexI));
              FKAPI.SetReferencedParent('BIGTABLE_'+IntToStr(TabI-1), 'INDEX_'+IntToStr(FieldIndexI));
            end;
          finally
              FKAPI.Free;
          end;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big table FKeys add failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table FKeys added OK.');
end;

procedure TMainForm.BigTblModFast;
var
  Trans: TMemDbTransaction;
  DBAPI: TMemAPIDatabase;
  FieldIndexI: integer;
  TabI: integer;
  TDatAPI: TMemAPITableData;
  Found: boolean;
  Data: TMemDBFieldDataRec;
  TMetAPI: TMemAPITableMetadata;
begin
  ClearUninitRec(Data);

  FTimeStamp := Now;

  DropBigFKeys;

  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TMetAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableMetadata) as TMemAPITableMetadata;
        try
          for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
            TMetAPI.DeleteIndex('INDEX_'+IntToStr(FieldIndexI));
        finally
          TMetAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big table drop indices failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table dropped indices OK.');
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TDatAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableData) as TMemAPITableData;
        try
          Found:= TDatAPI.Locate(ptFirst, '');
          while Found do
          begin
            for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
            begin
              TDatAPI.ReadField('FIELD_'+InttoStr(FieldIndexI), Data);
              Assert(Data.FieldType = ftInteger);
              Data.i32Val := Data.i32Val * 2;
              TDatAPI.WriteField('FIELD_'+InttoStr(FieldIndexI), Data);
            end;
            TDatAPI.Post;
            Found:= TDatAPI.Locate(ptNext, '');
          end;
        finally
          TDatAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big table mod data failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table data modded OK.');
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TMetAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableMetadata) as TMemAPITableMetadata;
        try
          for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
          begin
            TMetAPI.CreateIndex('INDEX_'+IntToStr(FieldIndexI), 'FIELD_'+InttoStr(FieldIndexI), [iaUnique]);
          end;
        finally
          TMetAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big table index add failed' + E.Message);
      raise;
    end;
  end;
  LogTimeIncr('Big table indexes added OK.');

  AddBigFKeys;
end;

procedure TMainForm.BigTblModSlow;
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TabI: integer;
  TDatAPI: TMemAPITableData;
  Found: boolean;
  FieldIndexI: integer;
  Data: TMemDBFieldDataRec;
begin
  ClearUninitRec(Data);
  FTimeStamp := Now;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TDatAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableData) as TMemAPITableData;
        try
          Found:= TDatAPI.Locate(ptFirst, '');
          while Found do
          begin
            for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
            begin
              TDatAPI.ReadField('FIELD_'+InttoStr(FieldIndexI), Data);
              Assert(Data.FieldType = ftInteger);
              Data.i32Val := Data.i32Val * 2;
              TDatAPI.WriteField('FIELD_'+InttoStr(FieldIndexI), Data);
            end;
            TDatAPI.Post;
            Found:= TDatAPI.Locate(ptNext, '');
          end;
        finally
          TDatAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Big table data modded OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Big table data mod failed' + E.Message);
      raise;
    end;
  end;
end;

procedure TMainForm.BigTblModClick(Sender: TObject);
var
  Start, N, ElFast, ElSlow: double;
begin
  FTimeStamp := Now;
  LogTimeIncr('This will take a moment (comparing different methods)...');
  Application.ProcessMessages;
  Start := Now;
  BigTblModFast;
  N := Now;
  LogTimeIncr('...');
  ElFast := N - Start;
  Start := N;
  BigTblModSlow;
  ElSlow := Now - Start;
  LogTimeIncr('Total time (fast): ' + ElapsedToTimeStr(ElFast));
  LogTimeIncr('Total time (slow): ' + ElapsedToTimeStr(ElSlow));
end;

procedure TMainForm.SynchronousCheckpoint;
var
  StartOpts: TMemDBStartOptions;
begin
  LogTimeIncr('Testing synchronous checkpoint...');
  Application.ProcessMessages;
  FTimeStamp := Now;
  if FDB.Checkpoint then
  begin
    LogTimeIncr('Checkpoint OK')
  end
  else
  begin
    LogTimeIncr('Cannot checkpoint at this time')
  end;
  FSession.Free;
  FSession  := nil;
  LogTimeIncr('Session closed...');
  FDB.StopDB;
  LogTimeIncr('DB stopped...');
  StartOpts := DefaultStartupOpts;
  StartOpts.RootLocation := DB_LOCATION;
  FDB.InitDB(StartOpts);
  LogTimeIncr('DB started...');
  FSession := FDB.StartSession;
  LogTimeIncr('Session running.');
end;

type
  TFillerThread = class(TThread)
  private
    FSession: TMemDBSession;
    ET: TDateTime;
    ErrMsg: string;
    WLow, WHigh: integer;
  protected
    procedure Execute; override;
  end;

  TCheckpointThread = class(TThread)
  private
    FSession: TMemDBSession;
    ET: TDateTime;
    ErrMsg: string;
  protected
    procedure Execute; override;
  end;

procedure TFillerThread.Execute;

const
  FILL_ROWS = 100;

var
  TR: TMemDBTransaction;
  TD: TMemAPITableData;
  DBAPI: TMemAPIDatabase;
  i, j: integer;
  DR: TMemDBFieldDataRec;
  NT: TDateTime;
begin
  ClearUninitRec(DR);
  j := 0;
  WLow := j;
  NT := Now;
  while (NT < ET) and not Terminated do
  begin
    //FlushBuffers to write lots of files, past the pending checkpoint.
    TR := FSession.StartTransaction(amWriteRWShare, amFlushBuffers, ilReadRepeatable);
    try
      DBAPI := Tr.GetAPI;
      try
        TD := DBAPI.GetAPIObjectFromEntity('AsyncCheckpointTbl', APITableData) as TMemAPITableData;
        try
          DR.FieldType := ftInteger;
          for i := 0 to FILL_ROWS do
          begin
            TD.Append;
            DR.i32Val := j;
            TD.WriteField('Field1', DR);
            TD.WriteField('Field2', DR);
            TD.WriteField('Field3', DR);
            TD.WriteField('Field4', DR);
            TD.Post;
            Inc(j);
          end;
        finally
          TD.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Tr.CommitAndFree;
      WHigh := Pred(j);
      Sleep(100);
    except
      on E: Exception do
      begin
        Tr.RollbackAndFree((E is EOutOfMemory) or (E is EThread));
        ErrMsg := E.Message;
        raise;
      end;
    end;
    NT := Now;
  end;
end;

procedure TCheckpointThread.Execute;
var
  NT: TDateTime;
begin
  NT := Now;
  while (NT < ET) and not Terminated do
  begin
    try
      if not FSession.ParentDB.Checkpoint(true) then
        raise Exception.Create('Checkpoint: DB not running.');
    except
      on E: Exception do
      begin
        ErrMsg := E.Message;
        raise;
      end;
    end;
    Sleep(8000);
    NT := Now;
  end;
end;

procedure TMainForm.AsynchronousCheckpoint;

  procedure SetupTable;
  var
    Trans: TMemDBTransaction;
    DBAPI: TMemAPIDatabase;
    TableMeta: TMemAPITableMetadata;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        DBAPI.CreateTable('AsyncCheckpointTbl');
        TableMeta := DBAPI.GetAPIObjectFromEntity('AsyncCheckpointTbl', APITableMetadata) as TMemAPITableMetadata;
        try
          TableMeta.CreateField('Field1', ftInteger);
          TableMeta.CreateField('Field2', ftInteger);
          TableMeta.CreateField('Field3', ftInteger);
          TableMeta.CreateField('Field4', ftInteger);
          TableMeta.CreateIndex('Index1', 'Field1', []);
          TableMeta.CreateIndex('Index2', 'Field2', []);
          TableMeta.CreateIndex('Index3', 'Field3', []);
          TableMeta.CreateIndex('Index4', 'Field4', []);
        finally
          TableMeta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('Created Async checkpoint table OK.');
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('Async checkpoint table, create failed: ' + E.Message);
        raise;
      end;
    end;
  end;


var
  FillerThread: TFillerThread;
  CheckpointThread: TCheckpointThread;
  ST: TDateTime;
  WLow, WHigh, RLow, RHigh: integer;
  StartOpts: TMemDBStartOptions;

  procedure CheckSanity;
  var
    TR: TMemDbTransaction;
    DBAPI: TMemAPIDatabase;
    TD: TMemAPITableData;
    f, l, i: integer;
    DR: TMemDbFieldDataRec;
  begin
    ClearUninitRec(DR);
    TR := FSession.StartTransaction(amReadShared, amLazyWrite, ilReadRepeatable);
    try
      DBAPI := Tr.GetAPI;
      try
        TD := DBAPI.GetAPIObjectFromEntity('AsyncCheckpointTbl', APITableData) as TMemAPITableData;
        try
          TD.Locate(ptFirst, 'Index1');
          if not TD.RowSelected then
            raise Exception.Create('No first row after async checkpoint');
          TD.ReadField('Field1', DR);
          if DR.FieldType <> ftInteger then
            raise Exception.Create('Unexpected field type after async checkpoint');
          f := DR.i32Val;
          RLow := f;

          TD.Locate(ptLast, 'Index1');
          if not TD.RowSelected then
            raise Exception.Create('No first row after async checkpoint');
          TD.ReadField('Field1', DR);
          if DR.FieldType <> ftInteger then
            raise Exception.Create('Unexpected field type after async checkpoint');
          l := DR.i32Val;
          RHigh := l;

          if (RLow <> WLow) or (RHigh <> WHigh) then
            raise Exception.Create('First and last row data does not agree.');

          for i := f to l do
          begin
            DR.FieldType := ftInteger;
            Dr.i32Val := i;
            TD.FindByIndex('Index4', DR);
            if not TD.RowSelected then
              raise Exception.Create('Rows not contiguous.');

            TD.ReadField('Field1', DR);
            if (DR.FieldType <> ftInteger)
              or (DR.i32Val <> i) then
                raise Exception.Create('Field values not consistent');
            TD.ReadField('Field2', DR);
            if (DR.FieldType <> ftInteger)
              or (DR.i32Val <> i) then
                raise Exception.Create('Field values not consistent');
            TD.ReadField('Field3', DR);
            if (DR.FieldType <> ftInteger)
              or (DR.i32Val <> i) then
                raise Exception.Create('Field values not consistent');
            TD.ReadField('Field4', DR);
            if (DR.FieldType <> ftInteger)
              or (DR.i32Val <> i) then
                raise Exception.Create('Field values not consistent');
          end;
        finally
          TD.Free;
        end;
      finally
        DBAPI.Free;
      end;
      tr.RollbackAndFree(false);
    except
      on E: Exception do
      begin
        Tr.RollbackAndFree((E is EOutOfMemory) or (E is EThread));
        LogtimeIncr('Error: ' + E.Message);
        raise;
      end;
    end;
  end;

begin
  LogTimeIncr('Testing asynchronous checkpoint (30 secs)...');
  Application.ProcessMessages;
  ResetClick(self);
  SetupTable;
  ST := Now;
  FillerThread := TFillerThread.Create(true);
  try
    FillerThread.FSession := FSession;
    //Keep filler thread running a bit longer
    //than checkpoint thread, so subsequent reload from
    //checkpoint in the middle of incr transactions.
    FillerThread.ET := ST + (25 / (3600.0 * 24.0));
    CheckpointThread := TCheckpointThread.Create(true);
    try
      CheckpointThread.FSession := FSession;
      CheckpointThread.ET := ST + (20 / (3600.0 * 24.0));

      CheckpointThread.Start;
      FillerThread.Start;
    finally
      CheckpointThread.WaitFor;
      CheckpointThread.Free;
    end;
  finally
    FillerThread.WaitFor;
    WLow := FillerThread.WLow;
    WHigh := FIllerThread.WHigh;
    FillerThread.Free;
  end;
  LogTimeIncr('Done some async checkpoints, now reload DB.');
  Application.ProcessMessages;
  FSession.Free;
  FSession  := nil;
  LogTimeIncr('Session closed...');
  FDB.StopDB;
  LogTimeIncr('DB stopped...');
  StartOpts := DefaultStartupOpts;
  StartOpts.RootLocation := DB_LOCATION;
  FDB.InitDB(StartOpts);
  LogTimeIncr('DB started...');
  FSession := FDB.StartSession;
  LogTimeIncr('Session running.');
  LogTimeIncr('Check DB sanity ...');
  CheckSanity;
  LogTimeIncr('Done!');
end;

procedure TMainForm.CheckpointBtnClick(Sender: TObject);
begin
  SynchronousCheckpoint;
  AsynchronousCheckpoint;
end;

type
  TConcurrentModThread = class(TThread)
    FFormatChange: boolean;
    FSession: TMemDBSession;
    FEvent: TEvent;
    FExcept: boolean;
    FMsg: string;
    procedure Execute; override;
  end;

procedure TConcurrentModThread.Execute;
var
  T: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  Dat: TMemAPITableData;
  Meta: TMemAPITableMetadata;
  DataRec: TMemDbFieldDataRec;

begin
  ClearUninitRec(DataRec);
  try
    if FFormatChange then
    begin
      T := FSession.StartTransaction(amWriteRWShare);
      try
        DBAPI := T.GetAPI;
        try
          Meta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
          try
            Meta.CreateField('IntField2', ftInteger);
            Meta.CreateIndex('IntIndex2', 'IntField2', []);
          finally
            Meta.Free;
          end;
        finally
          DBAPI.Free;
        end;
        FEvent.SetEvent;
        T.CommitAndFree;
      except
        T.RollbackAndFree;
        raise;
      end;
    end
    else
    begin
      FEvent.WaitFor(INFINITE);
      Sleep(20);
      //Long enough for other thread to start modifying, not long enough
      //for it to complete.
      T := FSession.StartTransaction(amWriteRWShare);
      try
        DBAPI := T.GetAPI;
        try
          Dat := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          try
            DataRec.FieldType := ftInteger;
            DataRec.i32Val := 42;
            Dat.FindByIndex('IntIndex', DataRec);
            DataRec.i32Val := 43;
            Dat.WriteField('IntField', DataRec);
            Dat.Post;
          finally
            Dat.Free;
          end;
        finally
          DBAPI.Free;
        end;
        T.CommitAndFree;
      except
        T.RollbackAndFree;
        raise;
      end;
    end;
  except
    on E: Exception do
    begin
      FExcept := true;
      FMsg := E.Message;
    end;
  end;
end;

procedure TMainForm.ConcurrencyBtnClick(Sender: TObject);

  { Specifically test some concurrency edge cases.
    Some of these can be tested deterministically, some can't. }
  procedure Setup;
  var
    T: TMemDBTransaction;
    DBAPI: TMemAPIDatabase;
    Meta: TMemAPITableMetadata;
  begin
    BasicTestBtnClick(Sender);
    T := FSession.StartTransaction(amWriteRWShare);
    try
      DBAPI := T.GetAPI;
      try
        Meta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
        try
          Meta.CreateIndex('Index1', 'Int', [iaUnique, iaNotZero]);
        finally
          Meta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      T.CommitAndFree;
      LogTimeIncr('Concurrency test setup OK');
    except
      on E: Exception do
      begin
        T.RollbackAndFree;
        LogTimeIncr(E.Message);
        raise;
      end;
    end;
  end;

  procedure RowEditDeleteConflict;
  var
    T1, T2: TMemDBTransaction;
    DBAPI1, DBAPI2: TMemAPIDatabase;
    Dat1, Dat2: TMemAPITableData;
    DataRec: TMemDbFieldDataRec;
    Pass, Pass2: boolean;
  begin
    ClearUninitRec(DataRec);
    Pass := false;
    Pass2 := false;
    if Limit < 42 then
    begin
      LogSkip('Skipped test. Set LIMIT >= 41');
      exit;
    end;
    //Reminder, table contains only odd numbered rows.

    //Check conflict with edit/delete at repeatable read iso,
    //caught early, not later on at txion commit time.
    T1 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadRepeatable);
    T2 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadRepeatable);
    try
      try
        try
          DBAPI1 := T1.GetAPI;
          DBAPI2 := T2.GetAPI;
          try
            Dat1 := DBAPI1.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            try
              DataRec.FieldType := ftInteger;
              DataRec.i32Val := 41;
              Dat1.FindByIndex('Index1', DataRec);
              Dat2.FindByIndex('Index1', DataRec);
              DataRec.i32Val := 84;
              Dat1.WriteField('Int', DataRec);
              Dat1.Post;
            finally
              Dat1.Free;
              Dat2.Free;
            end;
          finally
            DBAPI1.Free;
            DBAPI2.Free;
          end;
          T1.CommitAndFree;
          T1 := nil;
          Pass := true;
        except
          on E: Exception do
          begin
            LogTimeIncr('Error: ' + E.Message);
            raise;
          end;
        end;
        //Now do the later deletion here *after* T1 has comitted,
        //so the T2 error occurs at delete time, rather than later
        //transaction commit.
        DBAPI2 := T2.GetAPI;
        try
          Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          try
            DataRec.FieldType := ftInteger;
            DataRec.i32Val := 41;
            Dat2.FindByIndex('Index1', DataRec);
            Pass2 := true;
            Dat2.Delete;
            Pass2 := false;
          finally
            Dat2.Free;
          end;
        finally
          DBAPI2.Free;
        end;
        T2.CommitAndFree;
        T2 := nil;
        LogFail('Error: Transaction completed when expected conflict.');
      except
        on E: Exception do
        begin
          T2.RollbackAndFree;
          T2 := nil;
          if Pass and Pass2 then
            LogTimeIncr('Simultaneous row edit/delete detected OK (' + E.Message + ')')
          else
            raise;
        end;
      end;
    finally
      if Assigned(T1) then
        T1.RollbackAndFree;
      if Assigned(T2) then
        T2.RollbackAndFree;
    end;
  end;

  procedure RowEditCaughtEarly;
  var
    T1, T2: TMemDBTransaction;
    DBAPI1, DBAPI2: TMemAPIDatabase;
    Dat1, Dat2: TMemAPITableData;
    DataRec: TMemDbFieldDataRec;
    Pass, Pass2: boolean;
  begin
    ClearUninitRec(DataRec);

    Pass := false;
    Pass2 := false;
    if Limit < 42 then
    begin
      LogSkip('Skipped test. Set LIMIT >= 41');
      exit;
    end;
    //Reminder, table contains only odd numbered rows.

    //Check conflict with edit/edit at repeatable read iso,
    //caught early, not later on at txion commit time.
    T1 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadRepeatable);
    T2 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadRepeatable);
    try
      try
        try
          DBAPI1 := T1.GetAPI;
          DBAPI2 := T2.GetAPI;
          try
            Dat1 := DBAPI1.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            try
              DataRec.FieldType := ftInteger;
              DataRec.i32Val := 41;
              Dat1.FindByIndex('Index1', DataRec);
              Dat2.FindByIndex('Index1', DataRec);
              DataRec.i32Val := 84;
              Dat1.WriteField('Int', DataRec);
              Dat1.Post;
            finally
              Dat1.Free;
              Dat2.Free;
            end;
          finally
            DBAPI1.Free;
            DBAPI2.Free;
          end;
          T1.CommitAndFree;
          T1 := nil;
          Pass := true;
        except
          on E: Exception do
          begin
            LogTimeIncr('Error: ' + E.Message);
            raise;
          end;
        end;
        //Now do the later edit here *after* T1 has comitted,
        //so the T2 error occurs at post time, rather than later
        //transaction commit.
        DBAPI2 := T2.GetAPI;
        try
          Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          try
            DataRec.FieldType := ftInteger;
            DataRec.i32Val := 41;
            Dat2.FindByIndex('Index1', DataRec);
            DataRec.i32Val := 85;
            Dat2.WriteField('Int', DataRec);
            Pass2 := true;
            Dat2.Post;
            Pass2 := false;
          finally
            Dat2.Free;
          end;
        finally
          DBAPI2.Free;
        end;
        T2.CommitAndFree;
        T2 := nil;
        LogFail('Error: Transaction completed when expected conflict.');
      except
        on E: Exception do
        begin
          T2.RollbackAndFree;
          T2 := nil;
          if Pass and Pass2 then
            LogTimeIncr('Simultaneous row edit/edit early detect OK (' + E.Message + ')')
          else
            raise;
        end;
      end;
    finally
      if Assigned(T1) then
        T1.RollbackAndFree;
      if Assigned(T2) then
        T2.RollbackAndFree;
    end;
  end;

  procedure SimulRowEdit;
  var
    T1, T2: TMemDBTransaction;
    DBAPI1, DBAPI2: TMemAPIDatabase;
    Dat1, Dat2: TMemAPITableData;
    DataRec: TMemDbFieldDataRec;
    Pass: boolean;
  begin
    ClearUninitRec(DataRec);

    Pass := false;
    if Limit < 42 then
    begin
      LogSkip('Skipped test. Set LIMIT >= 41');
      exit;
    end;
    //Reminder, table contains only odd numbered rows.

    //Check conflict occurs even at lowest serialization level.
    T1 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadComitted);
    T2 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadComitted);
    try
      try
        try
          DBAPI1 := T1.GetAPI;
          DBAPI2 := T2.GetAPI;
          try
            Dat1 := DBAPI1.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            try
              DataRec.FieldType := ftInteger;
              DataRec.i32Val := 41;
              Dat1.FindByIndex('Index1', DataRec);
              Dat2.FindByIndex('Index1', DataRec);
              DataRec.i32Val := 84;
              Dat1.WriteField('Int', DataRec);
              Dat2.WriteField('Int', DataRec);
              Dat1.Post;
              Dat2.Post;
            finally
              Dat1.Free;
              Dat2.Free;
            end;
          finally
            DBAPI1.Free;
            DBAPI2.Free;
          end;
          T1.CommitAndFree;
          T1 := nil;
          Pass := true;
        except
          on E: Exception do
          begin
            LogTimeIncr('Error: ' + E.Message);
            raise;
          end;
        end;
        T2.CommitAndFree;
        T2 := nil;
        LogFail('Error: Transaction completed when expected conflict.');
      except
        on E: Exception do
        begin
          T2.RollbackAndFree;
          T2 := nil;
          if Pass then
            LogTimeIncr('Simultaneous row edit detected OK (' + E.Message + ')')
          else
            raise;
        end;
      end;
    finally
      if Assigned(T1) then
        T1.RollbackAndFree;
      if Assigned(T2) then
        T2.RollbackAndFree;
    end;
  end;

  procedure SerialisableRead;
  var
    T1, T2: TMemDBTransaction;
    DBAPI1, DBAPI2: TMemAPIDatabase;
    Dat1, Dat2: TMemAPITableData;
    DataRec: TMemDbFieldDataRec;
    Pass: boolean;
  begin
    ClearUninitRec(DataRec);

    Pass := false;
    if Limit < 42 then
    begin
      LogSkip('Skipped test. Set LIMIT >= 41');
      exit;
    end;
    //Reminder, table contains only odd numbered rows.

    //Check serialisable reads atomic
    T1 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadComitted);
    T2 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilSerialisable);
    try
      try
        try
          DBAPI1 := T1.GetAPI;
          DBAPI2 := T2.GetAPI;
          try
            Dat1 := DBAPI1.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            try
              DataRec.FieldType := ftInteger;
              DataRec.i32Val := 41;
              Dat1.FindByIndex('Index1', DataRec);
              Dat2.FindByIndex('Index1', DataRec);
              //Transaction 2 does not write field, only reads it.
              DataRec.i32Val := 84;
              Dat1.WriteField('Int', DataRec);
              Dat1.Post;
            finally
              Dat1.Free;
              Dat2.Free;
            end;
          finally
            DBAPI1.Free;
            DBAPI2.Free;
          end;
          T1.CommitAndFree;
          T1 := nil;
          Pass := true;
        except
          on E: Exception do
          begin
            LogTimeIncr('Error: ' + E.Message);
            raise;
          end;
        end;
        T2.CommitAndFree;
        T2 := nil;
        LogFail('Error: Transaction completed when expected conflict.');
      except
        on E: Exception do
        begin
          T2.RollbackAndFree;
          T2 := nil;
          if Pass then
            LogTimeIncr('Serialisable read conflict detected OK (' + E.Message + ')')
          else
            raise;
        end;
      end;
    finally
      if Assigned(T1) then
        T1.RollbackAndFree;
      if Assigned(T2) then
        T2.RollbackAndFree;
    end;
  end;

  procedure RepeatableRead;
  var
    T1, T2: TMemDBTransaction;
    DBAPI1, DBAPI2: TMemAPIDatabase;
    Dat1, Dat2: TMemAPITableData;
    DataRec: TMemDbFieldDataRec;
    Pass: boolean;
  begin
    ClearUninitRec(DataRec);

    Pass := false;
    if Limit < 42 then
    begin
      LogSkip('Skipped test. Set LIMIT >= 41');
      exit;
    end;
    //Reminder, table contains only odd numbered rows.

    //Check conflict occurs at ilReadRepeatable and above.
    Dat2 := nil;
    DBAPI2 := nil;
    T1 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadComitted);
    T2 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadRepeatable);
    try
      try
        try
          try
            DBAPI1 := T1.GetAPI;
            DBAPI2 := T2.GetAPI;
            try
              Dat1 := DBAPI1.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
              Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
              try
                DataRec.FieldType := ftInteger;
                DataRec.i32Val := 41;
                Dat1.FindByIndex('Index1', DataRec);
                Dat2.FindByIndex('Index1', DataRec);
                DataRec.i32Val := 84;
                Dat1.WriteField('Int', DataRec);
                Dat1.Post;
              finally
                Dat1.Free;
              end;
            finally
              DBAPI1.Free;
            end;
            T1.CommitAndFree;
            T1 := nil;
          except
            on E: Exception do
            begin
              LogTimeIncr('Error: ' + E.Message);
              raise;
            end;
          end;
          Pass := true;
          Dat2.WriteField('Int', DataRec);
          Dat2.Post;
        finally
          Dat2.Free;
          DBAPI2.Free;
        end;
        T2.CommitAndFree;
        T2 := nil;
        LogFail('Error: Transaction completed when expected conflict.');
      except
        on E: Exception do
        begin
          T2.RollbackAndFree;
          T2 := nil;
          if Pass then
            LogTimeIncr('Repeatable read conflict detected OK(' + E.Message + ')')
          else
            raise;
        end;
      end;
    finally
      if Assigned(T1) then
        T1.RollbackAndFree;
      if Assigned(T2) then
        T2.RollbackAndFree;
    end;
  end;

  procedure SerialisableRowAdd;
  var
    T1, T2: TMemDBTransaction;
    DBAPI1, DBAPI2: TMemAPIDatabase;
    Dat1, Dat2: TMemAPITableData;
    DataRec: TMemDbFieldDataRec;
    Pass: boolean;
  begin
    ClearUninitRec(DataRec);

    Pass := false;
    if Limit < 42 then
    begin
      LogSkip('Skipped test. Set LIMIT >= 41');
      exit;
    end;
    //Reminder, table contains only odd numbered rows.

    //Check serialisable reads atomic
    T1 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilReadComitted);
    T2 := FSession.StartTransaction(amWriteRWShare, amLazyWrite, ilSerialisable);
    try
      try
        try
          DBAPI1 := T1.GetAPI;
          DBAPI2 := T2.GetAPI;
          try
            Dat1 := DBAPI1.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            Dat2 := DBAPI2.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
            try
              DataRec.FieldType := ftInteger;
              DataRec.i32Val := 41;
              Dat1.FindByIndex('Index1', DataRec);
              Dat2.FindByIndex('Index1', DataRec);
              //Transaction 2 does not write field, only reads it.
              Dat1.Append;
              DataRec.i32Val := LIMIT + 20;
              Dat1.WriteField('Int', DataRec);
              Dat1.Post;
            finally
              Dat1.Free;
              Dat2.Free;
            end;
          finally
            DBAPI1.Free;
            DBAPI2.Free;
          end;
          T1.CommitAndFree;
          T1 := nil;
          Pass := true;
        except
          on E: Exception do
          begin
            LogTimeIncr('Error: ' + E.Message);
            raise;
          end;
        end;
        T2.CommitAndFree;
        T2 := nil;
        LogFail('Error: Transaction completed when expected conflict.');
      except
        on E: Exception do
        begin
          T2.RollbackAndFree;
          T2 := nil;
          if Pass then
            LogTimeIncr('Serialisable row addition conflict detected OK (' + E.Message + ')')
          else
            raise;
        end;
      end;
    finally
      if Assigned(T1) then
        T1.RollbackAndFree;
      if Assigned(T2) then
        T2.RollbackAndFree;
    end;
  end;

procedure ConcurrentFormatChangeAsync;

  var
    T: TMemDBTransaction;
    DBAPI: TMemAPIDatabase;
    TMeta: TMemAPITableMetadata;
    TDat: TMemAPITableData;
    i: integer;
    DataRec: TMemDbFieldDataRec;
    SyncEvent: TEvent;
    Mod1, Mod2: TConcurrentModThread;

  begin
    ClearUninitRec(DataRec);

    ResetClick(Sender);
    T := FSession.StartTransaction(amWriteExclusive);
    try
      DBAPI := T.GetAPI;
      try
        DBAPI.CreateTable('Test table');
        TMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
        try
          TMeta.CreateField('IntField', ftInteger);
          TMeta.CreateIndex('IntIndex', 'IntField', []);
        finally
          TMeta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      T.CommitAndFree;
    except
      on E: Exception do
      begin
        T.RollbackAndFree;
        LogTimeIncr('Error: ' + E.Message);
        raise;
      end;
    end;
    T := FSession.StartTransaction(amWriteExclusive);
    try
      DBAPI := T.GetAPI;
      try
        TDat := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
        try
          DataRec.FieldType := ftInteger;
          for i := 0 to Pred(BIG_ROWS div 5) do
          begin
            TDat.Append;
            DataRec.i32Val := i;
            TDat.WriteField('IntField', DataRec);
            TDat.Post;
          end;
        finally
          TDat.Free;
        end;
      finally
        DBAPI.Free;
      end;
      T.CommitAndFree;
    except
      on E: Exception do
      begin
        T.RollbackAndFree;
        LogTimeIncr('Error: ' + E.Message);
        raise;
      end;
    end;
    LogTimeIncr('Concurrent format change set-up OK');

    SyncEvent := TEvent.Create(nil, true, false, '');
    try
      Mod1 := nil;
      Mod2 := nil;
      try
        Mod1 := TConcurrentModThread.Create(true);
        with Mod1 do
        begin
          FFormatChange := true;
          FSession := MainForm.FSession;
          FEvent := SyncEvent;
        end;
        Mod2 := TConcurrentModThread.Create(true);
        with Mod2 do
        begin
          FFormatChange := false;
          FSession := MainForm.FSession;
          FEvent := SyncEvent;
        end;
        Mod2.Resume;
        Mod1.Resume;
        Mod1.WaitFor;
        Mod2.WaitFor;
        if Mod2.FExcept and not Mod1.FExcept then
        begin
          LogTimeIncr('Detected table modification conflict OK (' + Mod2.FMsg + ')');
        end
        else
        begin
          if Mod2.FExcept and Mod1.FExcept then
            LogFail('FAIL: More exceptions than expected:')
          else if (not Mod2.FExcept) and Mod1.FExcept then
            LogFail('FAIL: Different exceptions from expected:')
          else //(not Mod2.FExcept) and (not Mod1.FExcept)
            LogFail('FAIL: Fewer exceptions than expected:');
          if Mod1.FExcept then
            LogTimeIncr(' Format change thread: ' + Mod1.FMsg);
          if Mod2.FExcept then
            LogTimeIncr(' RowMod thread: ' + Mod2.FMsg);
        end;
      finally
        Mod1.Free;
        Mod2.Free;
      end;
    finally
      SyncEvent.Free;
    end;
  end;


  procedure ConcurrentFormatChangeSynchronous;

    procedure ConcurrentFormatChangeSetup;
    var
      T: TMemDBTransaction;
      DBAPI: TMemAPIDatabase;
      TMeta: TMemAPITableMetadata;
      TDat: TMemAPITableData;
      DataRec: TMemDbFieldDataRec;
      i: integer;
    begin
      ClearUninitRec(DataRec);

      ResetClick(Sender);
      T := FSession.StartTransaction(amWriteExclusive);
      try
        DBAPI := T.GetAPI;
        try
          DBAPI.CreateTable('Test table');
          TMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
          try
            TMeta.CreateField('IntField', ftInteger);
            TMeta.CreateIndex('IntIndex', 'IntField', []);
          finally
            TMeta.Free;
          end;
        finally
          DBAPI.Free;
        end;
        T.CommitAndFree;
      except
        on E: Exception do
        begin
          T.RollbackAndFree;
          LogTimeIncr('Error: ' + E.Message);
          raise;
        end;
      end;
      T := FSession.StartTransaction(amWriteExclusive);
      try
        DBAPI := T.GetAPI;
        try
          TDat := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          try
            DataRec.FieldType := ftInteger;
            for i := 0 to Pred(LIMIT) do
            begin
              TDat.Append;
              DataRec.i32Val := i;
              TDat.WriteField('IntField', DataRec);
              TDat.Post;
            end;
          finally
            TDat.Free;
          end;
        finally
          DBAPI.Free;
        end;
        T.CommitAndFree;
      except
        on E: Exception do
        begin
          T.RollbackAndFree;
          LogTimeIncr('Error: ' + E.Message);
          raise;
        end;
      end;
      LogTimeIncr('Concurrent format change set-up OK');
    end;


    procedure ConcFmtChange(FormatCommitFirst: boolean; FormatInternalFirst: boolean; Iso: TMDBIsolationLevel);

      procedure DoFormatChange(T: TMemDBTransaction);
      var
        DBAPI: TMemAPIDatabase;
        Meta: TMemAPITableMetadata;
      begin
        DBAPI := T.GetAPI;
        try
          Meta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
          try
            Meta.CreateField('IntField2', ftInteger);
            Meta.CreateIndex('IntIndex2', 'IntField2', []);
          finally
            Meta.Free;
          end;
        finally
          DBAPI.Free;
        end;
      end;

      procedure DoRowChange(T: TMemDBTransaction);
      var
        DBAPI: TMemAPIDatabase;
        Dat: TMemAPITableData;
        DataRec: TMemDbFieldDataRec;
      begin
        ClearUninitRec(DataRec);
        DBAPI := T.GetAPI;
        try
          Dat := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          try
            DataRec.FieldType := ftInteger;
            DataRec.i32Val := 42;
            Dat.FindByIndex('IntIndex', DataRec);
            DataRec.i32Val := 43;
            Dat.WriteField('IntField', DataRec);
            Dat.Post;
          finally
            Dat.Free;
          end;
        finally
          DBAPI.Free;
        end;
      end;

    var
      FmtT, RowT: TMemDBTransaction;
      FirstT, SecondT: TMemDBTransaction;
      ErrSecond: boolean;
      StrFirst, StrSecond: string;
    begin
      //use strs for logging here, exceptions later on.
      if FormatCommitFirst then
        StrFirst := 'Commit table format first'
      else
        StrFirst := 'Commit row change first';
      if FormatInternalFirst then
        StrSecond := 'Table format executed first'
      else
        StrSecond := 'Row change executed first';

      LogTimeIncr('Concurrent format change ('
        + MDBIsoStrings[Iso] + ', ' + StrFirst + ', ' + StrSecond + ')');

      FmtT := FSession.StartTransaction(amWriteRWShare, amLazyWrite, Iso);
      RowT := FSession.StartTransaction(amWriteRWShare, amLazyWrite, Iso);
      if FormatCommitFirst then
      begin
        FirstT := FmtT;
        SecondT := RowT;
      end
      else
      begin
        FirstT := RowT;
        SecondT := FmtT;
      end;
      ErrSecond := false;
      try
        try
          if FormatInternalFirst then
          begin
            DoFormatChange(FmtT);
            DoRowChange(RowT);
          end
          else
          begin
            DoRowChange(RowT);
            DoFormatChange(FmtT);
          end;
          FirstT.CommitAndFree;
        except
          on E: Exception do
          begin
            FirstT.RollbackAndFree;
            raise Exception.Create('Concurrent format change, First Txion failed: ' +E.Message);
          end;
        end;
        SecondT.CommitAndFree;
      except
        on E:Exception do
        begin
            ErrSecond := true;
            StrSecond := E.Message;
            SecondT.RollbackAndFree;
        end;
      end;

      //OK, what do we expect to happen?

      //iso ReadRepeatable.
      //Row Change First, Row commit first:
      //Expect works: format changes pin row after row commited.
      //Row change second, Row commit first.
      //Expect works: format changes pin row after row commited.
      //Row Change First, Row commit second:
      //Expect fails: Row commit (second txion) out of date.
      //Row change second, Row commit second.
      //Expect fails: Row commit (second txion) out of date.

      //iso Snapshot.
      //Row Change First, Row commit first:
      //Expect works: format changes pin row from latest, not from index.
      //Row change second, Row commit first.
      //Expect works: all row ops before format change pinning from latest.
      //Row Change First, Row commit second:
      //Expect fails: Whether pinned or not from index, fmt change between pin an commit.
      //Row change second, Row commit second.
      //Expect fails: Whether pinned or not from index, fmt change between pin an commit.

      if iso in [ilReadRepeatable, ilSnapshot] then
      begin
        if not (ErrSecond = FormatCommitFirst) then
          raise Exception.Create('Txion success not as expected for ilReadRepeatable');
      end
      else
        raise Exception.Create('Test run at unexpected iso level.');
    end;

  var
    FmtCommitFirst, FmtInternalFirst: boolean;
    Iso: TMDBIsolationLevel;

  begin
    for Iso := ilReadRepeatable to ilSnapshot do
    begin
      for FmtCommitFirst := false to true do
      begin
        for FmtInternalFirst := false to true do
        begin
          ConcurrentFormatChangeSetup;
          ConcFmtChange(FmtCommitFirst, FmtInternalFirst, Iso);
        end;
      end;
    end;
  end;

begin
  { Setup }
  { Simultaneous row edit, caught at txion commit. }
  Setup;
  SimulRowEdit;
  { Row edit delete conflict, with error caught during local delete,
    not at txion commit time. (Local index error paths). }
  Setup;
  RowEditDeleteConflict;
  { Row edit conflict caught early, not at txion commit.
    (Local index error paths). }
  Setup;
  RowEditCaughtEarly;
  { Serialisable read conflict }
  Setup;
  SerialisableRead;
  { Repeatable read write-conflict }
  Setup;
  RepeatableRead;
  { Serialisable row add }
  Setup;
  SerialisableRowAdd;
  { Change-format row mod }

  //We are not testing row-prohibit locks here, (unlike previous
  //non-deterministic test), so expect them not to play a part.
  //I am happy table/row prohibit locks work. Will add back another test
  //for them if that part of the code changes.
  ConcurrentFormatChangeSynchronous;

  //Now asynchrnous test which test row prohibit locks.
  LogTimeIncr('Warning: This test not deterministic, might fail ...');
  ConcurrentFormatChangeAsync;
end;

type
  TMultiModThread = class(TThread)
    FSession: TMemDBSession;
    FIndex: integer;
    FByTable: boolean;
    FParent: TMainForm;
    FExcept: boolean;
    FMsg: string;
    procedure Execute; override;
    procedure ModByTable;
    procedure ModByRow;
  end;

procedure TMultiModThread.Execute;
begin
  if FByTable then
    ModByTable
  else
    ModByRow;
end;

procedure TMultiModThread.ModByRow;
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TabI, RowI: integer;
  TDatAPI: TMemAPITableData;
  Found: boolean;
  FieldIndexI: integer;
  Data: TMemDBFieldDataRec;
begin
  ClearUninitRec(Data);
  Trans := FSession.StartTransaction(FParent.WMode, amLazyWrite, FParent.Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      for TabI := 0 to Pred(BIG_NTABLES) do
      begin
        TDatAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(TabI), APITableData) as TMemAPITableData;
        try
          RowI := 0;
          Found:= TDatAPI.Locate(ptFirst, '');
          while Found do
          begin
            if (RowI mod BIG_NTABLES) = FIndex then
            begin
              for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
              begin
                TDatAPI.ReadField('FIELD_'+InttoStr(FieldIndexI), Data);
                Assert(Data.FieldType = ftInteger);
                Data.i32Val := Data.i32Val + 10 * BIG_ROWS;
                TDatAPI.WriteField('FIELD_'+InttoStr(FieldIndexI), Data);
              end;
              TDatAPI.Post;
            end;
            Found:= TDatAPI.Locate(ptNext, '');
            Inc(RowI);
          end;
          Assert(RowI = BIG_ROWS);
        finally
          TDatAPI.Free;
        end;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      FExcept := true;
      FMsg := E.Message;
    end;
  end;
end;

procedure TMultiModThread.ModByTable;
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TDatAPI: TMemAPITableData;
  Found: boolean;
  FieldIndexI: integer;
  Data: TMemDBFieldDataRec;
begin
  ClearUninitRec(Data);
  Trans := FSession.StartTransaction(FParent.WMode, amLazyWrite, FParent.Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TDatAPI := DBAPI.GetAPIObjectFromEntity('BIGTABLE_'+IntToStr(FIndex), APITableData) as TMemAPITableData;
      try
        Found:= TDatAPI.Locate(ptFirst, '');
        while Found do
        begin
          for FieldIndexI := 0 to Pred(BIG_NINDEXES) do
          begin
            TDatAPI.ReadField('FIELD_'+InttoStr(FieldIndexI), Data);
            Assert(Data.FieldType = ftInteger);
            Data.i32Val := Data.i32Val * 2;
            TDatAPI.WriteField('FIELD_'+InttoStr(FieldIndexI), Data);
          end;
          TDatAPI.Post;
          Found:= TDatAPI.Locate(ptNext, '');
        end;
      finally
        TDatAPI.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      FExcept := true;
      FMsg := E.Message;
    end;
  end;
end;

procedure TMainForm.TblModMultiClick(Sender: TObject);

  procedure BigTblModGeneric(ByTable: boolean);
  var
    Threads: array of TMultiModThread;
    TabI: integer;
  begin
    SetLength(Threads, BIG_NTABLES);
    for TabI := 0 to Pred(BIG_NTABLES) do
    begin
      Threads[TabI] := TMultiModThread.Create(true) as TMultiModThread;
      with Threads[TabI] do
      begin
        FIndex := TabI;
        FByTable := ByTable;
        FParent := self;
        FSession := MainForm.FSession;
        Resume;
      end;
    end;
    for TabI := 0 to Pred(BIG_NTABLES) do
      with Threads[TabI] do
      begin
        WaitFor;
        if FExcept then
          LogtimeIncr('A worker thread raised an exception (' + FMsg + ')');
        Free;
      end;
  end;

  procedure BigTblModMultiByTable;
  begin
    BigTblModGeneric(true);
  end;

  procedure BigTblModMultiByRow;
  begin
    BigTblModGeneric(false);
  end;

var
  Start, N, ElFast, ElSlow: double;
begin
  if (WMode <> amWriteRWShare) then
  begin
    LogSkip('Need write mode to be RWShare. Done nothing.');
    exit;
  end;
  if (Iso >= ilSnapshot) then
  begin
    LogSkip('Need iso to be < ilSnapshot (for row ordering). Done nothing.');
    exit;
  end;

  FTimeStamp := Now;
  LogTimeIncr('This will take a moment (comparing different methods)...');
  Application.ProcessMessages;
  Start := Now;
  DropBigFKeys;
  BigTblModMultiByTable;
  LogTimeIncr('...');
  AddBigFKeys;
  N := Now;
  ElFast := N - Start;
  Start := N;
  BigTblModMultiByRow;
  ElSlow := Now - Start;
  LogTimeIncr('Total time (one thread per table): ' + ElapsedToTimeStr(ElFast));
  LogTimeIncr('Total time (threads interleaving rows): ' + ElapsedToTimeStr(ElSlow));
end;

procedure TMainForm.TstBlobsClick(Sender: TObject);
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableData: TMemAPITableData;
  TableMeta: TMemAPITableMetadata;
  SearchData, Data, IData: TMemDbFieldDataRec;
  i, j: integer;
  OK: boolean;
  PD: PAnsiChar;
  Names: TStringList;
  LclBlobSize: integer;

begin
  ClearUninitRec(SearchData);
  ClearUninitRec(IData);
  ClearUninitRec(Data);
  ResetClick(Sender);
  //Create a table with the right structure.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      Names := DBAPI.GetEntityNames;
      try
        if Names.IndexOf('Test table') >= 0 then
        begin
          LogTimeIncr('DelTable deleted: Test table');
          DBAPI.DeleteTableOrKey('Test table');
        end;
      finally
        Names.Free;
      end;
      DBAPI.CreateTable('Test table');
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.CreateField('Int', ftInteger);
        TableMeta.CreateIndex('IntIdx', 'Int', []);
        TableMeta.CreateField('Blob', ftBlob);
        TableMeta.CreateIndex('BlobIdx', 'Blob', []);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;

    LogTimeIncr('Blob table setup OK');
  except
    Trans.RollbackAndFree;
    LogTimeIncr('Blob table setup failed');
    raise;
  end;

  //Add some data.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        for i := 0 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Int', Data);
          TableData.Post;
        end;
        try
          ClearUninitRec(Data);
          OK := TableData.Locate(ptFirst, '');
          while OK do
          begin
            IData.FieldType := ftInteger;
            TableData.ReadField('Int', IData);
            if (IData.i32Val mod 2) = 0 then
              LclBlobSize := BLOB_SIZE
            else
              LclBlobSize := BLOB_SIZE div 2;

            Data.FieldType := ftBlob;
            Data.size := LclBlobSize;
            if not Assigned(Data.Data) then
              GetMem(Data.Data, LclBlobSize);
            FillChar(Data.Data^, LclBlobSize, IData.i32Val);
            TableData.WriteField('Blob', Data);
            TableData.Post;
            OK := TableData.Locate(ptNext, '');
          end;
        finally
          FreeMem(Data.Data);
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Blob test (1) OK');
  except
    Trans.RollbackAndFree;
    LogTimeIncr('Blob test (1) failed');
    raise;
  end;

  //Modify a byte in the blobs to check replay from journal.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        ClearUninitRec(Data);
        OK := TableData.Locate(ptFirst, '');
        while OK do
        begin
          IData.FieldType := ftInteger;
          TableData.ReadField('Int', IData);
          i := IData.i32Val;
          Data.FieldType := ftBlob;
          TableData.ReadField('Blob', Data);
          //Find out how big our buffer needs to be.
          if Data.size > 0 then
          begin
            GetMem(Data.Data, Data.size);
            try
              //Get the actual data.
              TableData.ReadField('Blob', Data);
              //Mod one byte.
              PAnsiChar(Data.Data)^ := #42;
              //Write back.
              TableData.WriteField('Blob', Data);
            finally
              FreeMem(Data.Data);
              ClearUninitRec(Data);
            end;
          end;

          //Re-read back see if OK after write to local copy.

          Data.FieldType := ftBlob;
          TableData.ReadField('Blob', Data);
          //Find out how big our buffer needs to be.
          if Data.size > 0 then
          begin
            GetMem(Data.Data, Data.size);
            try
              //Get the actual data.
              TableData.ReadField('Blob', Data);
              PD := Data.Data;
              for j := 0 to Pred(Data.size) do
              begin
                if j = 0  then
                begin
                  if PD^ <> #42 then
                    raise Exception.Create('Blob test (2) failed.');
                end
                else
                begin
                  if PD^ <> AnsiChar(i) then
                    raise Exception.Create('Blob test (2) failed.');
                end;
                Inc(PD);
              end;
            finally
              FreeMem(Data.Data);
              ClearUninitRec(Data);
            end;
          end;
          TableData.Post;
          OK := TableData.Locate(ptNext, '');
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Blob test (2) OK');
  except
    Trans.RollbackAndFree;
    LogTimeIncr('Blob test (2) failed');
    raise;
  end;

  //Now check that the blob data is as we expect, after commited
  //all the way back AB buffers, and re-read.
  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        OK := TableData.Locate(ptFirst, '');
        while OK do
        begin
          Data.FieldType := ftInteger;
          TableData.ReadField('Int', Data);
          i := Data.i32Val;
          ClearUninitRec(Data);
          Data.FieldType := ftBlob;
          TableData.ReadField('Blob', Data);
          //Find out how big our buffer needs to be.
          if Data.size > 0 then
          begin
            GetMem(Data.Data, Data.size);
            try
              //Get the actual data.
              TableData.ReadField('Blob', Data);
              PD := Data.Data;
              for j := 0 to Pred(Data.size) do
              begin
                if j = 0  then
                begin
                  if PD^ <> #42 then
                    raise Exception.Create('Blob test (3) failed.');
                end
                else
                begin
                  if PD^ <> AnsiChar(i) then
                    raise Exception.Create('Blob test (3) failed.');
                end;
                Inc(PD);
              end;
            finally
              FreeMem(Data.Data);
              ClearUninitRec(Data);
            end;
          end;
          OK := TableData.Locate(ptNext, '');
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Blob test (3) OK');
  except
    Trans.RollbackAndFree;
    LogTimeIncr('Blob test (3) failed');
    raise;
  end;

  //Search for an existent, and nonexistent blob.
  if LIMIT > 50 then
  begin
    Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
        try
          FillChar(SearchData, sizeof(SearchData), 0);
          SearchData.FieldType := ftBlob;
          // #50 divides by 2, so BLOB_SIZE alloc needed.
          SearchData.size := BLOB_SIZE;
          GetMem(SearchData.Data, SearchData.size);
          try
            //Search for a blob we know exists.
            FillChar(SearchData.Data^, SearchData.size, #50);
            PAnsiChar(SearchData.Data)^ := #42;
            OK := TableData.FindByIndex('BlobIdx', SearchData);
            if not OK then
              raise Exception.Create('Blob test (4) - find blob failed');
            //And one that we know doesn't.
            PD := PAnsiChar(SearchData.Data);
            for i := 0 to Pred(SearchData.size) do
            begin
              PD^ := AnsiChar(i);
              Inc(PD);
            end;
            OK := TableData.FindByIndex('BlobIdx', SearchData);
            if OK then
              raise Exception.Create('Blob test (4) - find blob succeeded erroneously.');
          finally
            FreeMem(SearchData.Data);
            FillChar(SearchData, sizeof(SearchData), 0);
          end;
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.RollbackAndFree;
      LogTimeIncr('Blob test (4) OK');
    except
      Trans.RollbackAndFree;
      LogTimeIncr('Blob test (4) Failed.');
      raise;
    end;
  end
  else
    LogSkip('Blob test (4): WARNING. Skipped test, set LIMIT to a higher value (50+).');
end;


procedure TMainForm.FindEdgeTestClick(Sender: TObject);

const
  DUP_FACTOR = 3;

var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableData: TMemAPITableData;
  TableMeta: TMemAPITableMetadata;
  SearchData, Data: TMemDbFieldDataRec;
  i, j: Integer;
  OK: boolean;
begin
  ClearUninitRec(SearchData);
  ClearUninitRec(Data);
  ResetClick(Sender);

  //Create a table with the right structure.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      if Assigned(TableMeta) then
      begin
        TableMeta.Free;
        DBAPI.DeleteTableOrKey('Test table');
      end;

      DBAPI.CreateTable('Test table');
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.CreateField('Int', ftInteger);
        TableMeta.CreateIndex('IntIdx', 'Int', []);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Edge test OK (1)');
  except
    Trans.RollbackAndFree;
    LogTimeIncr('Edge test failed (1)');
    raise;
  end;

  //Add some data.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        for i := 0 to Pred(DUP_FACTOR) do
        begin
          for j := 0 to LIMIT do
          begin
            TableData.Append;
            Data.FieldType := ftInteger;
            Data.i32Val := j;
            TableData.WriteField('Int', Data);
            TableData.Post;
          end;
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Edge test OK (2)');
  except
    Trans.RollbackAndFree;
    LogTimeIncr('Edge test failed (2)');
    raise;
  end;

  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        SearchData.FieldType := ftInteger;
        SearchData.i32Val := LIMIT div 2;

        i := 0;
        //Use top level API's to check location of records with same field.
        OK := TableData.FindByIndex('IntIdx', SearchData);
        if OK then
          Inc(i);
        while OK do
        begin
          //Go through previous recs.
          OK := TableData.Locate(ptPrevious, 'IntIdx');
          if OK then
          begin
            TableData.ReadField('Int', Data);
            OK := OK and DataRecsSame(Data, SearchData);
            if OK then
              Inc(i);
          end;
        end;
        OK := TableData.FindByIndex('IntIdx', SearchData);
        while OK do
        begin
          //Go through next recs.
          OK := TableData.Locate(ptNext, 'IntIdx');
          if OK then
          begin
            TableData.ReadField('Int', Data);
            OK := OK and DataRecsSame(Data, SearchData);
            if OK then
              Inc(i);
          end;
        end;
        if i <> DUP_FACTOR then
          LogFail('Edge test failed (3)');

        //Use somewhat internal API's to do the same searching.
        i := 0;
        j := 0;
        OK := TableData.FindEdgeByIndex(ptFirst, 'IntIdx', SearchData);
        while OK do
        begin
          Inc(i);
          OK := TableData.Locate(ptNext, 'IntIdx');
          if OK then
          begin
            TableData.ReadField('Int', Data);
            OK := OK and DataRecsSame(Data, SearchData);
          end;
        end;

        OK := TableData.FindEdgeByIndex(ptLast, 'IntIdx', SearchData);
        while OK do
        begin
          Inc(j);
          OK := TableData.Locate(ptPrevious, 'IntIdx');
          if OK then
          begin
            TableData.ReadField('Int', Data);
            OK := OK and DataRecsSame(Data, SearchData);
          end;
        end;
        if i <> DUP_FACTOR then
          LogFail('Edge test failed (4)');
        if j <> DUP_FACTOR then
          LogFail('Edge test failed (5)');

      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    LogTimeIncr('Edge test OK (3)');
  finally
    Trans.CommitAndFree;
  end;

  //Delete all the rows, and append new data for a slightly different
  //test. Test more thorough navigation through deleted rows.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst);
        while TableData.RowSelected do
          TableData.Delete;
        //Now populate with all the integers.
        Data.FieldType := ftInteger;
        for i := 1 to LIMIT do
        begin
          Data.i32Val := i;
          TableData.Append;
          TableData.WriteField('Int', Data);
          TableData.Post;
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Edge test OK (4)');
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      LogFail('Edge test failed (4)');
      raise;
    end;
  end;

  //Now just check that we can delete 2 rows out of 3, and still iterate
  //through on an index, and also the null index (row order) OK.

  //Do *not* run this at ilSnapshot or higher - depends on intrinsic row order,
  //which snapshot iso does not give us.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, ilReadRepeatable);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        //Now cheekily use the fact that the rows are in order to delete two
        //rows out of every three.
        //We happen to know that the number-ishness of things should stay
        //in order, but that's an implementation detail which DB users will not
        //rely on in general.
        i := 1;
        TableData.Locate(ptFirst);
        while TableData.RowSelected do
        begin
          if (i mod 3) = 1 then
            TableData.Locate(ptNext)
          else
            TableData.Delete; //Locates ptNext as well.
          Inc(i);
        end;
        //OK, and with two thirds of the rows deleted, now test
        //5a Locate (by null) function.
        //Row order preserved is impl detail here.
        i := -2;
        TableData.Locate(ptFirst);
        while TableData.RowSelected do
        begin
          TableData.ReadField('Int', Data);
          Assert(Data.FieldType = ftInteger);
          Assert(Data.i32Val = i + 3);
          i := Data.i32Val;
          TableData.Locate(ptNext);
        end;
        //5b Locate (by index) function.
        //Things should definitely be in order.
        Assert(Data.FieldType = ftInteger);
        Data.i32Val := 1; //Lowest still in table.
        i := -2;
        OK := TableData.Locate(ptFirst, 'IntIdx');
        Assert(OK);
        while OK do
        begin
          TableData.ReadField('Int', Data);
          Assert(Data.i32Val = i+ 3);
          i := Data.i32Val;
          OK := TableData.Locate(ptNext, 'IntIdx');
        end;

        //5c Edge (by index) function, just check OK with value in table,
        //not in table etc.
        Data.i32Val := 1;
        OK := TableData.FindEdgeByIndex(ptFirst, 'IntIdx', Data);
        Assert(OK);
        OK := TableData.FindEdgeByIndex(ptLast, 'IntIdx', Data);
        Assert(OK);
        Data.i32Val := 5;
        OK := TableData.FindEdgeByIndex(ptFirst, 'IntIdx', Data);
        Assert(not OK);
        OK := TableData.FindEdgeByIndex(ptLast, 'IntIdx', Data);
        Assert(not OK);
      finally
        TableData.Free;
      end;
    finally
      Trans.RollbackAndFree;
    end;
    LogTimeIncr('Edge test OK (5)');
  except
    on E: Exception do
    begin
      LogTimeIncr('Edge test failed (5).');
      raise;
    end;
  end;
end;


procedure TMainForm.FKTestClick(Sender: TObject);
begin
  FKTestBase(Sender);
  FKTestSameTable(Sender);
end;

procedure TMainForm.FKTestSameTable(Sender: TObject);

  procedure SetBaseTableStructure();
  var
    Trans: TMemDbTransaction;
    DBAPI: TMemAPIDatabase;
    TableMeta: TMemAPITableMetadata;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
        try
          if not Assigned(TableMeta) then
          begin
            DBAPI.CreateTable('FKTestTableMaster');
            TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
            TableMeta.CreateField('MasterKey', ftInteger);
            TableMeta.CreateIndex('MasterKeyIdx', 'MasterKey', [iaUnique, iaNotZero]);
            TableMeta.CreateField('KeyReferrer', ftInteger);
            TableMeta.CreateIndex('KeyReferrerIdx', 'KeyReferrer', [iaNotZero]);
          end;
        finally
          TableMeta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('Foreign key (same table) test setup failed.');
        raise;
      end;
    end;
  end;

  procedure SetBaseRowSet;
  var
    i: integer;
    Data: TMemDbFieldDataRec;
    Trans: TMemDBTransaction;
    DBAPI: TMemAPIDatabase;
    TableData: TMemAPITableData;
  begin
    ClearUninitRec(Data);
    //Delete all existing rows, but keep table intact and present.
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
        try
          Data.FieldType := ftInteger;
          for i := 1 to LIMIT do
          begin
            TableData.Append;
            Data.i32Val := i;
            TableData.WriteField('MasterKey', Data);
            Data.i32Val := Succ(LIMIT - i);
            TableData.WriteField('KeyReferrer', Data);
            TableData.Post;
          end;
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('FK test (same table) set base row set OK.');
    except
      on E:Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('FK test (same table) set base row set Failed.');
        raise;
      end;
    end;
  end;

  procedure AddFKSameTable();
  var
    Trans: TMemDbTransaction;
    DBAPI: TMemAPIDatabase;
    FKey: TMemAPIForeignKey;

  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        DBAPI.CreateForeignKey('ForeignKey1');
        FKey := DBAPI.GetAPIObjectFromEntity('ForeignKey1', APIForeignKey) as TMemAPIForeignKey;
        try
          FKey.SetReferencingChild('FKTestTableMaster', 'KeyReferrerIdx');
          FKey.SetReferencedParent('FKTestTableMaster','MasterKeyIdx');
        finally
          FKey.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('FK Test same table, add foreign key relationship OK.');
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('FK Test same table, add foreign key relationship failed.');
        raise;
      end;
    end;
  end;

  procedure BreakFKSameTable();
  //Break in two ways - once by limit + 1 in master,
  //Once by limit + 1 in referrer.
  var
    RowSel: integer;
    Pass, BreakReferred: boolean;
    Trans: TMemDbTransaction;
    DBAPI: TMemAPIDatabase;
    TblData: TMemApiTableData;
    Data: TMemDbFieldDataRec;
    FieldToChange: string;
    IndexToChange: string;
  begin
    ClearUninitRec(Data);
    RowSel := Succ(Random(LIMIT)); //1 to Limit.
    for BreakReferred := Low(BreakReferred) to High(BreakReferred) do
    begin
      Pass := false;
      Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
      try
        DBAPI := Trans.GetAPI;
        try
          TblData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
          try
            Data.FieldType := ftInteger;
            Data.i32Val := RowSel;
            if BreakReferred then
            begin
              FieldToChange := 'KeyReferrer';
              IndexToChange := 'KeyReferrerIdx';
            end
            else
            begin
              FieldToChange := 'MasterKey';
              IndexToChange := 'MasterKeyIdx';
            end;

            if not TblData.FindByIndex(IndexToChange, Data) then
              raise Exception.Create('Expected to find field: '
                + FieldToChange + ' with value: ' +IntToStr(RowSel));
            Data.i32Val := Succ(LIMIT);
            TblData.WriteField(FieldToChange, Data);
            TblData.Post;
          finally
            TblData.Free;
          end;
        finally
          DBAPI.Free;
        end;
        Pass := true;
        Trans.CommitAndFree;
      except
        on E: Exception do
        begin
          Trans.RollbackAndFree;
          if Pass then
          begin
            LogTimeIncr('FK same table, foreign key violation OK.');
          end
          else
          begin
            LogTimeIncr('FK same table, foreign key violation failed.');
            raise;
          end;
        end;
      end;
    end;
  end;

begin
  ResetClick(Sender);
  SetBaseTableStructure();
  SetBaseRowSet();
  AddFKSameTable();
  BreakFKSameTable();
end;

procedure TMainForm.FKTestBase(Sender: TObject);
var
  Trans: TMemDBTRansaction;
  DBAPI: TMemAPIDatabase;
  TableMeta: TMemAPITableMetadata;
  TableData: TMemAPITableData;
  FKey: TMemAPIForeignKey;
  Data, Data2: TMemDbFieldDataRec;
  Pass: boolean;
  EntityNames: TStringList;

  procedure DelRows;
  begin
    //Delete all existing rows, but keep table intact and present.
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
        try
          TableData.Locate(TMemAPIPosition.ptFirst);
          while TableData.RowSelected do
          begin
            TableData.Delete;
          end;
        finally
          TableData.Free;
        end;
        TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
        try
          TableData.Locate(TMemAPIPosition.ptFirst);
          while TableData.RowSelected do
          begin
            TableData.Delete;
          end;
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('FK test delete rows OK.');
    except
      on E:Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('FK test delete rows failed.');
        raise;
      end;
    end;
  end;

  procedure SetBaseRowSet;
  var
    i: integer;
    Data: TMemDbFieldDataRec;
  begin
    ClearUninitRec(Data);
    //Delete all existing rows, but keep table intact and present.
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
        try
          Data.FieldType := ftInteger;
          for i := 1 to LIMIT do
          begin
            TableData.Append;
            Data.i32Val := i;
            TableData.WriteField('MasterKey', Data);
            TableData.Post;
          end;
        finally
          TableData.Free;
        end;
        TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
        try
          Data.FieldType := ftInteger;
          for i := 1 to LIMIT do
          begin
            TableData.Append;
            Data.i32Val := i;
            TableData.WriteField('ReferringField', Data);
            TableData.Post;
          end;
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('FK test set base row set OK.');
    except
      on E:Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('FK test set base row set Failed.');
        raise;
      end;
    end;
  end;

  procedure CreateBasicFKTables;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        EntityNames := DBAPI.GetEntityNames;
        try
          if EntityNames.IndexOf('FKTestTableMaster') < 0 then
          begin
            DBAPI.CreateTable('FKTestTableMaster');
            TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
            try
              TableMeta.CreateField('MasterKey', ftInteger);
              TableMeta.CreateIndex('MasterKeyIdx', 'MasterKey', [iaUnique, iaNotZero]);
            finally
              TableMeta.Free;
            end;
          end;
          if EntityNames.IndexOf('FKTestTableSub') < 0 then
          begin
            DBAPI.CreateTable('FKTestTableSub');
            TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
            try
              TableMeta.CreateField('ReferringField', ftInteger);
              TableMeta.CreateIndex('ReferringFieldIdx', 'ReferringField', [iaNotZero]);
            finally
              TableMeta.Free;
            end;
          end;
        finally
          EntityNames.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('Foreign key test setup failed.');
        raise;
      end;
    end;
  end;

  procedure AddExtraFields;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
        try
          TableMeta.CreateField('MasterKey2', ftInteger);
        finally
          TableMeta.Free;
        end;
        TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
        try
          TableMeta.CreateField('ReferringField2', ftInteger);
        finally
          TableMeta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('FK Test 3a, master key add fields OK.');
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('FK Test 3a, master key add fields failed.');
        raise;
      end;
    end;
  end;

  procedure DupFieldsNewFK;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableMeta := DBAPI.GetApiObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
        TableData := DBAPI.GetApiObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
        try
          TableMeta.CreateIndex('MasterKey2Idx', 'MasterKey2', [iaUnique, iaNotZero]);
          TableData.Locate(ptFirst, '');
          while TableData.RowSelected do
          begin
            TableData.ReadField('MasterKey', Data);
            TableData.WriteField('MasterKey2', Data);
            TableData.Post;
            TableData.Locate(ptNext, '');
          end;
        finally
          TableMeta.Free;
          TableData.Free;
        end;
        TableMeta := DBAPI.GetApiObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
        TableData := DBAPI.GetApiObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
        try
          TableMeta.CreateIndex('ReferringField2Idx', 'ReferringField2', []);
          TableData.Locate(ptFirst, '');
          while TableData.RowSelected do
          begin
            TableData.ReadField('ReferringField', Data);
            TableData.WriteField('ReferringField2', Data);
            TableData.Post;
            TableData.Locate(ptNext, '');
          end;
        finally
          TableMeta.Free;
          TableData.Free;
        end;
        DBAPI.CreateForeignKey('ForeignKey2');
        FKey := DBAPI.GetAPIObjectFromEntity('ForeignKey2', APIForeignKey) as TMemAPIForeignKey;
        try
          FKey.SetReferencingChild('FKTestTableSub', 'ReferringField2Idx');
          FKey.SetReferencedParent('FKTestTableMaster','MasterKey2Idx');
        finally
          FKey.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
        LogTimeIncr('FK Test 3b, master key populate fields OK.');
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('FK Test 3b, master key populate fields failed.');
        raise;
      end;
    end;
  end;

begin
  ClearUninitRec(Data);
  ClearUninitRec(Data2);
  ResetClick(Sender);

  CreateBasicFKTables;

  //Test 1.
  //Add rows satisfying FK relationship to both tables (Base row set).
  SetBaseRowSet;

  //Add FK, check all OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      DBAPI.CreateForeignKey('ForeignKey1');
      FKey := DBAPI.GetAPIObjectFromEntity('ForeignKey1', APIForeignKey) as TMemAPIForeignKey;
      try
        FKey.SetReferencingChild('FKTestTableSub', 'ReferringFieldIdx');
        FKey.SetReferencedParent('FKTestTableMaster','MasterKeyIdx');
      finally
        FKey.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 1, add foreign key relationship OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 1, add foreign key relationship failed.');
      raise;
    end;
  end;

  //Test 1a.
  //Remove FK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      DBAPI.DeleteTableOrKey('ForeignKey1');
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 1a, delete foreign key relationship failed.');
      raise;
    end;
  end;


  //Add extra row in Referring, re-add FK (all in same transaction).
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := LIMIT + 50;
        TableData.WriteField('ReferringField', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;

      DBAPI.CreateForeignKey('ForeignKey1');
      FKey := DBAPI.GetAPIObjectFromEntity('ForeignKey1', APIForeignKey) as TMemAPIForeignKey;
      try
        FKey.SetReferencingChild('FKTestTableSub', 'ReferringFieldIdx');
        FKey.SetReferencedParent('FKTestTableMaster','MasterKeyIdx');
      finally
        FKey.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 1a, foreign key violation (same transaction) failed.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 1a, foreign key violation (same transaction) OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 1a, foreign key violation (same transaction) failed.');
        raise;
      end;
    end;
  end;

  //Test 1b.
  //Remove row in master, re-add FK (all in same transaction)
  DelRows;

  SetBaseRowSet;

  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Locate(TMemAPIPosition.ptFirst);
        TableData.Delete;
      finally
        TableData.Free;
      end;
      DBAPI.CreateForeignKey('ForeignKey1');
      FKey := DBAPI.GetAPIObjectFromEntity('ForeignKey1', APIForeignKey) as TMemAPIForeignKey;
      try
        FKey.SetReferencingChild('FKTestTableSub', 'ReferringFieldIdx');
        FKey.SetReferencedParent('FKTestTableMaster','MasterKeyIdx');
      finally
        FKey.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 1b, foreign key violation (same transaction) failed.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 1b, foreign key violation (same transaction) OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 1b, foreign key violation (same transaction) failed.');
        raise;
      end;
    end;
  end;


  //Test2.
  //Set base Row set.
  DelRows;
  SetBaseRowSet;
  //Add FK, check all OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      DBAPI.CreateForeignKey('ForeignKey1');
      FKey := DBAPI.GetAPIObjectFromEntity('ForeignKey1', APIForeignKey) as TMemAPIForeignKey;
      try
        FKey.SetReferencingChild('FKTestTableSub', 'ReferringFieldIdx');
        FKey.SetReferencedParent('FKTestTableMaster','MasterKeyIdx');
      finally
        FKey.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 2, add foreign key failed.');
      raise;
    end;
  end;

  //Test 2a.
  //Add a row to referring (different key).
  //Try to commit, check fails.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := LIMIT + 50;
        TableData.WriteField('ReferringField', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 2a, foreign key violation (separate transaction) failed.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 2a, foreign key violation (separate transaction) OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 2a, foreign key violation (separate transaction) failed.');
        raise;
      end;
    end;
  end;

  //Test 2b.
  //Remove a row from master,
  //Try to commit, check fails.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Locate(TMemAPIPosition.ptFirst);
        TableData.Delete;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 2b, foreign key violation (separate transaction) failed.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 2b, foreign key violation (separate transaction) OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 2b, foreign key violation (separate transaction) failed.');
        raise;
      end;
    end;
  end;

  //Test 2c.
  //Change referring row to something else (different key)
  //Try to commit, check fails.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        TableData.ReadField('ReferringField', Data);
        Assert(Data.FieldType = ftInteger);
        Inc(Data.i32Val, LIMIT + 50);
        TableData.WriteField('ReferringField', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 2c, foreign key violation (separate transaction) failed.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 2c, foreign key violation (separate transaction) OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 2c, foreign key violation (separate transaction) failed.');
        raise;
      end;
    end;
  end;

  //Test 2d. Change a master row to something else (key not in referring)
  //Try to commit, check fails.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        TableData.ReadField('MasterKey', Data);
        Assert(Data.FieldType = ftInteger);
        Inc(Data.i32Val, LIMIT + 50);
        TableData.WriteField('MasterKey', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 2d, foreign key violation (separate transaction) failed.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 2d, foreign key violation (separate transaction) OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 2d, foreign key violation (separate transaction) failed.');
        raise;
      end;
    end;
  end;

  //Test 2e.
  //Add duplicate row in referring table,
  //check addition set pruned (debugger),
  //FK relationship still satisfied.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        TableData.ReadField('ReferringField', Data);
        TableData.Append;
        TableData.WriteField('ReferringField', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 2e, dup rows OK.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 2e, dup rows failed.');
      raise;
    end;
  end;

  //Test 2f.
  //Remove existing row in master table,
  //but add new row with same key.
  //check deletion set pruned (debugger).
  //FK relation still holds.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        TableData.ReadField('MasterKey', Data);
        TableData.Delete;
        TableData.Append;
        TableData.WriteField('MasterKey', Data);
        TableData.Post
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 2f, master key moved OK.');
  //Check fails.
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 2f, master key moved failed.');
      raise;
    end;
  end;

  //Test 3.
  //Field / index rearrangement and simul FK add/check.

  //Test 3a.
  //Add extra fields to both tables, in preparation for...
  //Dup row contents, add indexes, and add dup foreign key.
  //Check FK checking OK, even when index being added.
  AddExtraFields;

  //Test 3b.
  //Extra fields now added, so ...
  //Dup row contents, add indexes, and add dup foreign key.
  //Check FK checking OK, even when index being added.
  DupFieldsNewFK;

  //Test 3c.
  //Add data to dependent table whilst deleting fields from master.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      EntityNames := DBAPI.GetEntityNames;
      try
        if EntityNames.IndexOf('ForeignKey1') >= 0 then
          DBAPI.DeleteTableOrKey('ForeignKey1');
      finally
        EntityNames.Free;
      end;
      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('MasterKeyIdx');
        TableMeta.DeleteField('MasterKey');
      finally
        TableMeta.Free;
      end;
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.u32Val := LIMIT + 100;
        TableData.WriteField('ReferringField', Data);
        TableData.WriteField('ReferringField2', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 3c, delete fields whilst FK reverify failed.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 3c, delete fields whilst FK reverify OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 3c, delete fields whilst FK reverify failed.');
        raise;
      end;
    end;
  end;

  //Test 3d.
  //Delete data from master table whilst deleting fields from child.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      EntityNames := DBAPI.GetEntityNames;
      try
        if EntityNames.IndexOf('ForeignKey1') >= 0 then
          DBAPI.DeleteTableOrKey('ForeignKey1');
      finally
        EntityNames.Free;
      end;

      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('ReferringFieldIdx');
        TableMeta.DeleteField('ReferringField');
      finally
        TableMeta.Free;
      end;
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, 'MasterKeyIdx');
        TableData.Delete;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('FK Test 3d, delete fields whilst FK reverify failed.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('FK Test 3d, delete fields whilst FK reverify OK.')
      end
      else
      begin
        LogTimeIncr('FK Test 3d, delete fields whilst FK reverify failed.');
        raise;
      end;
    end;
  end;

  //3e.
  //Do same set of deletes without changing data rows
  //check OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      EntityNames := DBAPI.GetEntityNames;
      try
        if EntityNames.IndexOf('ForeignKey1') >= 0 then
          DBAPI.DeleteTableOrKey('ForeignKey1');
      finally
        EntityNames.Free;
      end;

      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('ReferringFieldIdx');
        TableMeta.DeleteField('ReferringField');
      finally
        TableMeta.Free;
      end;
      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('MasterKeyIdx');
        TableMeta.DeleteField('MasterKey');
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 3e, delete multiple indices and fields OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 3e, delete multiple indices and fields failed.');
      raise;
    end;
  end;

  //Test4.
  //Check table / index renames - rename *everything*.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.RenameField('MasterKey2', 'MasterKey');
        TableMeta.RenameIndex('MasterKey2Idx', 'MasterKeyIdx');
      finally
        TableMeta.Free;
      end;
      TableMeta := DBAPI.GetApiObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.RenameField('ReferringField2', 'ReferringField');
        TableMeta.RenameIndex('ReferringField2Idx', 'ReferringFieldIdx');
      finally
        TableMeta.Free;
      end;
      DBAPI.RenameTableOrKey('FKTestTableMaster', 'FKTestTableMaster_');
      DBAPI.RenameTableOrKey('FKTestTableSub', 'FKTestTableSub_');
      DBAPI.RenameTableOrKey('ForeignKey2', 'ForeignKey1');
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 4, rename everything OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 4, rename everything failed.');
      raise;
    end;
  end;

  //OK, now check the one remaining pathological case where,
  //we re-arrange fields (thus generating new indexes), whilst also
  //changing fields in such a way that the addition/deletetion lists are pruned,
  //and check that the FK relationship still holds.
  ResetClick(Sender);

  CreateBasicFKTables;

  SetBaseRowSet;

  AddExtraFields;

  DupFieldsNewFK;

  //5a Remove the old FK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      EntityNames := DBAPI.GetEntityNames;
      try
        if EntityNames.IndexOf('ForeignKey1') >= 0 then
          DBAPI.DeleteTableOrKey('ForeignKey1');
      finally
        EntityNames.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 5a, remove old FK (in prep for test).');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 5a, remove old FK failed.');
      raise;
    end;
  end;

  //5b Remove re-add data into the master table, whilst deleting fields
  //from child, and check still passes.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('ReferringFieldIdx');
        TableMeta.DeleteField('ReferringField');
      finally
        TableMeta.Free;
      end;
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        TableData.ReadField('MasterKey', Data);
        TableData.ReadField('MasterKey2', Data2);
        TableData.Delete;
        TableData.Append;
        TableData.WriteField('MasterKey', Data);
        TableData.WriteField('MasterKey2', Data2);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 5b. Delete re-add from master whilst child fields changed OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 5b. Delete re-add from master whilst child fields changed failed.');
      raise;
    end;
  end;

  //5c Add duplicate row in referring table, whilst deleting fields from master
  //and check still passes.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        TableData.ReadField('ReferringField2', Data);
        TableData.Append;
        TableData.WriteField('ReferringField2', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
      TableMeta := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('MasterKeyIdx');
        TableMeta.DeleteField('MasterKey');
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('FK Test 5c. Dup add to child whilst master fields changed OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('FK Test 5c. Dup add to child whilst master fields changed failed');
      raise;
    end;
  end;
end;


procedure TMainForm.FormCreate(Sender: TObject);
var
  Item: TListBoxItem;
  i: integer;
  StartOpts: TMemDBStartOptions;
begin
  DBStartTime := Now;
  FTimeStamp := DBStartTime;
  try
    FDB := TMemDB.Create;
    StartOpts := DefaultStartupOpts;
    StartOpts.RootLocation := DB_LOCATION;
    FDB.InitDB(StartOpts);
    FSession := FDB.StartSession;
    LogTimeIncr('DB load time.');
  except
    on E: Exception do
    begin
      LogTimeIncr(E.Message);
      FSession := nil;
      FDB.Free;
      FDB := nil;
      for i := 0 to ComponentCount - 1 do
        if Components[I] is TButton then
          TButton(Components[I]).Enabled := False;
      LogTimeIncr('Controls disabled, fix the DB files and restart the app.');
    end;
  end;

  LogTimeIncr(DB_LOCATION);
  Item := TListBoxItem.Create(RModeCombo);
  Item.Text := MDBAccessModeStrings[amReadShared];
  Item.Tag := Ord(amReadShared);
  RModeCombo.AddObject(Item);

  Item := TListBoxItem.Create(RModeCombo);
  Item.Text := MDBAccessModeStrings[amReadRWShare];
  Item.Tag := Ord(amReadRWShare);
  RModeCombo.AddObject(Item);

  RModeCombo.ItemIndex := 0; //amReadShared.

  Item := TListBoxItem.Create(WModeCombo);
  Item.Text := MDBAccessModeStrings[amWriteRWShare];
  Item.Tag := Ord(amWriteRWShare);
  WModeCombo.AddObject(Item);

  Item := TListBoxItem.Create(WModeCombo);
  Item.Text := MDBAccessModeStrings[amWriteExclusive];
  Item.Tag := Ord(amWriteExclusive);
  WModeCombo.AddObject(Item);

  WModeCombo.ItemIndex := 1; //amWriteExclusive;

  Item := TListBoxItem.Create(IsoCombo);
  Item.Text := MDBIsoStrings[ilReadComitted];
  Item.Tag := Ord(ilReadComitted);
  IsoCombo.AddObject(Item);

  Item := TListBoxItem.Create(IsoCombo);
  Item.Text := MDBIsoStrings[ilReadRepeatable];
  Item.Tag := Ord(ilReadRepeatable);
  IsoCombo.AddObject(Item);

  Item := TListBoxItem.Create(IsoCombo);
  Item.Text := MDBIsoStrings[ilSnapshot];
  Item.Tag := Ord(ilSnapshot);
  IsoCombo.AddObject(Item);

  Item := TListBoxItem.Create(IsoCombo);
  Item.Text := MDBIsoStrings[ilSerialisable];
  Item.Tag := Ord(ilSerialisable);
  IsoCombo.AddObject(Item);

  IsoCombo.ItemIndex := 1; //ilReadRepeatable
{$IFOPT C-}
  FreeAndNil(DbgLabel);
{$ENDIF}
  WrapTestButtons;
end;

procedure TMainForm.FormDestroy(Sender: TObject);
begin
  FDB.Free;
  FDB := nil;
  FTestClicks.Free;
  FTestClicks := nil;
end;

procedure TMainForm.IndexTest2Click(Sender: TObject);
var
  Pass: boolean;
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableMeta: TMemAPITableMetadata;
  TableData: TMemAPITableData;
  i: integer;
  Data: TMemDbFieldDataRec;

  procedure DelTable;
  var
    Names: TStringList;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        Names := DBAPI.GetEntityNames;
        try
          if Names.IndexOf('IndexTest') >= 0 then
          begin
            LogTimeIncr('DelTable deleted: IndexTest');
            DBAPI.DeleteTableOrKey('IndexTest');
          end;
        finally
          Names.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('IndexTest DelTable OK.');
    except
      on E:Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('IndexTest DelTable failed.');
        raise;
      end;
    end;
  end;

  procedure DelRows;
  begin
    //Delete all existing rows, but keep table intact and present.
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
        try
          Pass := TableData.Locate(TMemAPIPosition.ptFirst);
          while TableData.RowSelected do
          begin
            TableData.Delete;
          end;
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('Index test delete rows OK.');
    except
      on E:Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('Index test delete rows failed.');
        raise;
      end;
    end;
  end;

begin
  ClearUninitRec(Data);
  FTimeStamp := Now;
  DelTable;

  //1. Test Index constraint checking on newly created table with added index.
  //1a) Unique values nonzero.
  //1ai) Pass case.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      LogTimeIncr('Creating: IndexTest');
      DBAPI.CreateTable('IndexTest');
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateField('Field1', ftInteger);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Index test 1a failed.');
      raise;
    end;
  end;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateIndex('Index1', 'Field1', [iaUnique, iaNotZero]);
        for i := 1 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Field1',Data);
          TableData.Post;
        end;
      finally
        TableMeta.Free;
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Index test 1ai OK.');
  except
    on E:Exception do
    begin
      LogTimeIncr('Index test 1ai failed.');
      Trans.RollbackAndFree;
      raise;
    end;
  end;

  DelTable;

  //1b) Unique values, one zero.
  //1bi) Fail case.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      LogTimeIncr('Creating: IndexTest');
      DBAPI.CreateTable('IndexTest');
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateField('Field1', ftInteger);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Index test 1b OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Index test 1b failed.');
      raise;
    end;
  end;

  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateIndex('Index1', 'Field1', [iaUnique, iaNotZero]);
        for i := 0 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Field1',Data);
          TableData.Post;
        end;
      finally
        TableMeta.Free;
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('Index test 1bi failed. (commited OK when shouldn''t)');
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('Index test 1bi OK.')
      end
      else
      begin
        LogTimeIncr('Index test 1bi failed. (failed before commit)');
        raise;
      end;
    end;
  end;

  DelTable;

  //1c) A duplicate value.
  //1ci) Fail case.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      LogTimeIncr('Creating: IndexTest');
      DBAPI.CreateTable('IndexTest');
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateField('Field1', ftInteger);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Index test 1c OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Index test 1c failed.');
      raise;
    end;
  end;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateIndex('Index1', 'Field1', [iaUnique, iaNotZero]);
        for i := 1 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Field1',Data);
          TableData.Post;
        end;
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := 7;
        TableData.WriteField('Field1',Data);
        TableData.Post;
      finally
        TableMeta.Free;
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('Index test 1ci failed. (commited OK when shouldn''t)');
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('Index test 1ci OK.')
      end
      else
      begin
        LogTimeIncr('Index test 1ci failed.  (failed before commit)');
        raise;
      end;
    end;
  end;


  DelRows;

  //1d
  //Now, create the index (we expected previous test to fail).
  //... and leave it in place.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableMetadata)  as TMemAPITableMetadata;
      try
        TableMeta.CreateIndex('Index1', 'Field1', [iaUnique, iaNotZero]);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Index test 1d OK');
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Index test 1d failed');
      raise;
    end;
  end;

  //2. Test Index constraint checking on updated table with previously added index.
  //2a) Unique values nonzero.
  //2ai) Pass case.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
      try
        for i := 1 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Field1',Data);
          TableData.Post;
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Index test 2a OK.');
  except
    on E:Exception do
    begin
      LogTimeIncr('Index test 2a failed.');
      Trans.RollbackAndFree;
      raise;
    end;
  end;

  DelRows;

  //2b) Unique values, one zero.
  //2bii) Fail case.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
      try
        for i := 0 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Field1',Data);
          TableData.Post;
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('Index test 2bi failed. (commited OK when shouldn''t)');
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('Index test 2bi OK.')
      end
      else
      begin
        LogTimeIncr('Index test 2bi failed.  (failed before commit)');
        raise;
      end;
    end;
  end;

  DelRows;

  //2c) A duplicate value.
  //2cii) Fail case.
  Pass := false;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('IndexTest', APITableData)  as TMemAPITableData;
      try
        for i := 1 to LIMIT do
        begin
          TableData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i;
          TableData.WriteField('Field1',Data);
          TableData.Post;
        end;
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := 7;
        TableData.WriteField('Field1',Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('Index test 2ci failed. (commited OK when shouldn''t)');
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('Index test 2ci OK.')
      end
      else
      begin
        LogTimeIncr('Index test 2ci failed.  (failed before commit)');
        raise;
      end;
    end;
  end;
end;

procedure TMainForm.BasicTraversal(Sender: TObject);
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableMeta: TMemAPITableMetadata;
  TableData: TMemAPITableData;
  i: Integer;
  DataRec: TMemDBFieldDataRec;
  Sum, Sum2: integer;
  FindRet: boolean;
  //Find near tests.
  Pass: boolean;
  FirstFail: string;
  Got, Lower, Upper, LastEven, Mid: integer;

  procedure NearFail(const Msg: string);
  begin
    if Pass then
      FirstFail := Msg;
    Pass := false;
  end;

begin
  ClearUninitRec(DataRec);
  ResetClick(Sender);

  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      DBAPI.CreateTable('TraversalTest');
      TableMeta := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.CreateField('IntField', ftInteger);
        TableMeta.CreateIndex('IntIndex', 'IntField', []);
      finally
        TableMeta.Free;
      end
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Basic Traversal 1 OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Basic Traversal 1 failed: ' + E.Message);
      raise;
    end;
  end;

  //Fill with data in order.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        ClearUninitRec(DataRec);
        DataRec.FieldType := ftInteger;
        for i := 0 to LIMIT do
        begin
          TableData.Append;
          DataRec.i32Val := i;
          TableData.WriteField('IntField', DataRec);
          TableData.Post;
        end
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Basic Traversal 2 OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Basic Traversal 2 failed: ' + E.Message);
      raise;
    end;
  end;

  //Check basic traverse in order (no internal index).
  //Lower isolation value to get native row order.
  Trans := FSession.StartTransaction(RMode, amLazyWrite, ilReadRepeatable);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, '');
        for i := 0 to LIMIT do
        begin
          TableData.ReadField('IntField', DataRec);
          if (DataRec.FieldType <> ftInteger)
            or (DataRec.i32Val <> i)then
              raise Exception.Create('Basic traversal 3 failed (bad value)');
          TableData.Locate(ptNext);
        end;
        if TableData.RowSelected then
          raise Exception.Create('Basic traversal 3 failed (wrong # items)');
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Basic traversal 3 OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Basic Traversal 3 failed: ' + E.Message);
      raise;
    end;
  end;

  //Check basic traverse via explicit index.
  Sum := 0;
  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst, 'IntIndex');
        for i := 0 to LIMIT do
        begin
          Inc(Sum, i);
          TableData.ReadField('IntField', DataRec);
          if (DataRec.FieldType <> ftInteger)
            or (DataRec.i32Val <> i)then
              raise Exception.Create('Basic traversal 4 failed (bad value)');
          TableData.Locate(ptNext, 'IntIndex');
        end;
        if TableData.RowSelected then
          raise Exception.Create('Basic traversal 4 failed (wrong # items)');
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Basic traversal 4 OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Basic Traversal 4 failed: ' + E.Message);
      raise;
    end;
  end;

  //Check basic traverse via implicit internal index.
  Sum2 := 0;
  //Now read using implicit internal index at snapshot Iso.
  Trans := FSession.StartTransaction(RMode, amLazyWrite, ilSnapshot);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        TableData.Locate(ptFirst);
        for i := 0 to LIMIT do
        begin
          TableData.ReadField('IntField', DataRec);
          if (DataRec.FieldType <> ftInteger) then
              raise Exception.Create('Basic traversal 5 failed (bad field type)');
          Inc(Sum2, DataRec.i32Val);
          TableData.Locate(ptNext);
        end;
        if TableData.RowSelected then
          raise Exception.Create('Basic traversal 5 failed (wrong # items)');
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    if Sum2 <> Sum then
      raise Exception.Create('Basic traversal 5 failed. Values do not sum as expected.');
    Trans.CommitAndFree;
    LogTimeIncr('Basic traversal 5 OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Basic Traversal 5 failed: ' + E.Message);
      raise;
    end;
  end;

  //Now check basic find operations.
  Trans := FSession.StartTransaction(RMode, amLazyWrite, ilSnapshot);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        DataRec.FieldType := ftInteger;
        for i := -LIMIT to 2*LIMIT do
        begin
          DataRec.i32Val := i;
          FindRet := TableData.FindByIndex('IntIndex', DataRec);
          if TableData.RowSelected <> FindRet then
            raise Exception.Create('Find return value does not agree with row selection');
          if FindRet <> ((i >= 0) and (i <= LIMIT)) then
          begin
            if FindRet then
              raise Exception.Create('Found value not expected in table: ' +IntToStr(i))
            else
              raise Exception.Create('Could not find expected value in table:' + IntToStr(i));
          end;
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    if Sum2 <> Sum then
      raise Exception.Create('Basic find 1 failed. Values do not sum as expected.');
    Trans.CommitAndFree;
    LogTimeIncr('Basic find 1 OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Basic find 1 failed: ' + E.Message);
      raise;
    end;
  end;

  //Find near (inexact) tests, single field index.
  //Delete the odd values, so that there are gaps between the keys.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        DataRec.FieldType := ftInteger;
        i := 1;
        while i <= LIMIT do
        begin
          DataRec.i32Val := i;
          if not TableData.FindByIndex('IntIndex', DataRec) then
            raise Exception.Create('Could not find value to delete: ' + IntToStr(i));
          TableData.Delete;
          Inc(i, 2);
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Find near setup (odd values deleted) OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Find near setup failed: ' + E.Message);
      raise;
    end;
  end;

  //Search near every value from below the first row to above the last.
  //Even values are exact matches. Anything else must land on one of the
  //two neighbouring rows, and one step Next from below must reach the
  //upper neighbour.
  LastEven := LIMIT - (LIMIT mod 2);
  Pass := true;
  FirstFail := '';
  Trans := FSession.StartTransaction(RMode, amLazyWrite, ilSnapshot);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
      try
        for i := -3 to LIMIT + 3 do
        begin
          if i < 0 then
          begin
            Lower := -1; //None.
            Upper := 0;
          end
          else if i > LastEven then
          begin
            Lower := LastEven;
            Upper := -1; //None.
          end
          else if Odd(i) then
          begin
            Lower := i - 1;
            Upper := i + 1;
          end
          else
          begin
            Lower := i;
            Upper := i;
          end;
          DataRec.FieldType := ftInteger;
          DataRec.i32Val := i;
          FindRet := TableData.FindNearByIndex('IntIndex', DataRec);
          if FindRet <> TableData.RowSelected then
            NearFail('Return value does not agree with row selection: ' + IntToStr(i))
          else if not FindRet then
            NearFail('Nothing found near: ' + IntToStr(i))
          else
          begin
            TableData.ReadField('IntField', DataRec);
            Got := DataRec.i32Val;
            if (Got <> Lower) and (Got <> Upper) then
              NearFail('Near ' + IntToStr(i) + ' found ' + IntToStr(Got))
            else if (Got < i) and (Upper >= 0) then
            begin
              if not TableData.Locate(ptNext, 'IntIndex') then
                NearFail('Next after near ' + IntToStr(i) + ' found nothing')
              else
              begin
                TableData.ReadField('IntField', DataRec);
                if DataRec.i32Val <> Upper then
                  NearFail('Next after near ' + IntToStr(i) + ' found '
                    + IntToStr(DataRec.i32Val));
              end;
            end;
          end;
        end;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    if Pass then
      LogTimeIncr('Find near 1 (single field) OK')
    else
      LogFail('Find near 1 (single field) failed: ' + FirstFail);
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Find near 1 (single field) failed: ' + E.Message);
      raise;
    end;
  end;

  //Rows deleted in this transaction cannot be pinned, so this also
  //exercises the retry to the next visible row either side.
  //Delete the six even values from Mid to Mid + 10, near the middle of the
  //table; searches near them must land on Mid - 2 or Mid + 12.
  Mid := (LIMIT div 4) * 2;
  if (Mid - 2 >= 0) and (Mid + 12 <= LastEven) then
  begin
    Pass := true;
    FirstFail := '';
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('TraversalTest', APITableData) as TMemAPITableData;
        try
          DataRec.FieldType := ftInteger;
          i := Mid;
          while i <= Mid + 10 do
          begin
            DataRec.i32Val := i;
            if not TableData.FindByIndex('IntIndex', DataRec) then
              raise Exception.Create('Could not find value to delete: ' + IntToStr(i));
            TableData.Delete;
            Inc(i, 2);
          end;
          for i := Mid - 1 to Mid + 11 do
          begin
            DataRec.FieldType := ftInteger;
            DataRec.i32Val := i;
            if not TableData.FindNearByIndex('IntIndex', DataRec) then
              NearFail('Nothing found near (own deletes): ' + IntToStr(i))
            else
            begin
              TableData.ReadField('IntField', DataRec);
              Got := DataRec.i32Val;
              if (Got <> Mid - 2) and (Got <> Mid + 12) then
                NearFail('Near ' + IntToStr(i) + ' (own deletes) found ' + IntToStr(Got));
            end;
          end;
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.RollbackAndFree; //Deliberate: leave the rows in place.
      if Pass then
        LogTimeIncr('Find near 2 (own deletes) OK')
      else
        LogFail('Find near 2 (own deletes) failed: ' + FirstFail);
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('Find near 2 (own deletes) failed: ' + E.Message);
        raise;
      end;
    end;
  end
  else
    LogSkip('Find near 2 (own deletes): skipped, set LIMIT to 22 or more.');

  //Empty table: nothing to be near.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      DBAPI.CreateTable('NearEmptyTest');
      TableMeta := DBAPI.GetAPIObjectFromEntity('NearEmptyTest', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.CreateField('IntField', ftInteger);
        TableMeta.CreateIndex('IntIndex', 'IntField', []);
      finally
        TableMeta.Free;
      end
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Find near 3 (empty table) setup failed: ' + E.Message);
      raise;
    end;
  end;
  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('NearEmptyTest', APITableData) as TMemAPITableData;
      try
        DataRec.FieldType := ftInteger;
        DataRec.i32Val := 42;
        FindRet := TableData.FindNearByIndex('IntIndex', DataRec);
        Pass := not (FindRet or TableData.RowSelected);
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    if Pass then
      LogTimeIncr('Find near 3 (empty table) OK')
    else
      LogFail('Find near 3 (empty table) failed: found a row.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Find near 3 (empty table) failed: ' + E.Message);
      raise;
    end;
  end;

end;

//Basic test of indexing.
procedure TMainForm.IndexTestClick(Sender: TObject);
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableMeta: TMemAPITableMetadata;
  TableData: TMemAPITableData;
  Data: TMemDbFieldDataRec;
begin
  ClearUninitRec(Data);
  BasicTestBtnClick(Sender);
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        TableMeta.CreateIndex('Index1', 'Int', [iaUnique, iaNotZero]);
        TableData.Locate(ptFirst, '');
        TableData.Delete;
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := LIMIT + 345;
        TableData.WriteField('Int', Data);
        Data.FieldType := ftUint64;
        Data.u64Val := LIMIT + 345;
        TableData.WriteField('U64', Data);
        Data.FieldType := ftUnicodeString;
        Data.sVal := IntToStr(LIMIT + 345);
        TableData.WriteField('String', Data);
        Data.FieldType := ftDouble;
        Data.dVal := LIMIT + 345;
        TableData.WriteField('Double', Data);
        Data.FieldType := ftGuid;
        Data.gVal := TestGuidFromInt(LIMIT + 345);
        TableData.WriteField('Guid', Data);
        TableData.Post;

        TableData.Locate(ptLast, '');
        TableData.ReadField('Int', Data);
        Inc(Data.i32Val, LIMIT + 37);
        TableData.WriteField('Int', Data);
        TableData.ReadField('U64', Data);
        Inc(Data.u64Val, LIMIT + 37);
        TableData.WriteField('U64', Data);
        TableData.ReadField('String', Data);
        Data.sVal := Data.sVal + IntToStr(LIMIT + 37);
        TableData.WriteField('String', Data);
        TableData.ReadField('Double', Data);
        Data.dVal := Data.dVal + LIMIT + 37;
        TableData.WriteField('Double', Data);
        Data.FieldType := ftGuid;
        Data.gVal := TestGuidFromInt(LIMIT + 37);
        TableData.WriteField('Guid', Data);
        TableData.Post;

      finally
        TableMeta.Free;
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Table add data with index OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Table add data with index failed: ' + E.Message);
      raise;
    end;
  end;

  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.CreateIndex('Index2', 'U64', [iaUnique, iaNotZero]);
        TableMeta.CreateIndex('Index3', 'String', [iaUnique, iaNotZero]);
        TableMeta.CreateIndex('Index4', 'Double', [iaUnique, iaNotZero]);
        TableMeta.CreateIndex('Index5', 'Guid', [iaUnique, iaNotZero]);
        TableMeta.CreateIndex('Index2Fourth', 'U64', []);
        TableMeta.CreateIndex('Index2Fifth', 'U64', []);
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Table add multiple indices OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Table add multiple indices failed: ' + E.Message);
      raise;
    end;
  end;

    //Delete index and associated field.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      try
        TableMeta.DeleteIndex('Index1');
        TableMeta.DeleteField('Int');
      finally
        TableMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Table delete index and field OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Table delete index and field failed: ' + E.Message);
      raise;
    end;
  end;

    //Delete field whilst adding indices.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TableMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      TableData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        //Add /delete indices at same time as add/deleting deleting field.
        TableMeta.DeleteIndex('Index2');
        TableMeta.DeleteIndex('Index2Fourth');
        TableMeta.DeleteIndex('Index2Fifth');
        TableMeta.DeleteField('U64');
        TableMeta.CreateField('U64Second', ftUint64);
        TableMeta.CreateIndex('Index2Second', 'U64Second', []);
        TableMeta.CreateIndex('Index2Third', 'U64Second', []);
      finally
        TableMeta.Free;
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Table add/delete multiple indexes simultaneously OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Table add/delete multiple indexes simultaneously failed: ' + E.Message);
      raise;
    end;
  end;

  BasicTraversal(Sender);
end;

procedure TMainForm.MFFKeyTestClick(Sender: TObject);
var
  Trans:TMemDBTransaction;
  Pass: boolean;

  procedure PopulateRowsInTransaction;
  var
    i,j,k: integer;
    TableData1, TableData2: TMemAPITableData;
    Data: TMemDbFieldDataRec;
    DBAPI: TMemAPIDatabase;

  begin
    ClearUninitRec(Data);
    DBAPI := Trans.GetAPI;
    try
      TableData1 := DBAPI.GetApiObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      TableData2 := DBAPI.GetApiObjectFromEntity('FKTestTableSub', APITableData) as TMemAPiTableData;
      try
        for i := 1 to LIMIT_CUBEROOT do
          for j := 1 to LIMIT_CUBEROOT do
            for k := 1 to LIMIT_CUBEROOT do
            begin
              TableData1.Append;
              TableData2.Append;
              Data.FieldType := ftInteger;
              Data.i32Val := i;
              TableData1.WriteField('MasterKey1', Data);
              TableData2.WriteField('ReferringField1', Data);
              Data.FieldType := ftUnicodeString;
              Data.sVal := IntToStr(j);
              TableData1.WriteField('MasterKey2',Data);
              TableData2.WriteField('ReferringField2', Data);
              Data.FieldType := ftGuid;
              FillChar(Data.gVal, sizeof(Data.gVal),0);
              Data.gVal.D3 := k;
              TableData1.WriteField('MasterKey3', Data);
              TableData2.WriteField('ReferringField3', Data);
              TableData1.Post;
              TableData2.Post;
            end;
      finally
        TableData1.Free;
        TableData2.Free;
      end;
    finally
      DBAPI.Free;
    end;
  end;

  procedure CreateTablesInTransaction;
  var
    FNames: TMDBFieldNames;
    DBAPI: TMemAPIDatabase;
    TableMeta: TMemAPITableMetadata;
    Names: TStringList;
  begin
    DBAPI := Trans.GetAPI;
    try
      Names := DBAPI.GetEntityNames;
      try
        if Names.IndexOf('FKTestTableMaster') < 0 then
        begin
          DBAPI.CreateTable('FKTestTableMaster');
          TableMeta := DBAPI.GetApiObjectFromEntity('FKTestTableMaster', APITableMetadata) as TMemAPITableMetadata;
          try
            //Fields in different order in tables, for checking.
            TableMeta.CreateField('MasterKey2', ftUnicodeString);
            TableMeta.CreateField('MasterKey1', ftInteger);
            TableMeta.CreateField('MasterKey3', ftGuid);
            SetLength(FNames,2);
            FNames[0] := 'MasterKey1';
            FNames[1] := 'MasterKey2';
            TableMeta.CreateMultiFieldIndex('MasterKeyIdx2', FNames, [iaNotZero]);
            FNames[1] := 'MasterKey3';
            TableMeta.CreateMultiFieldIndex('MasterKeyIdx3', FNames, [iaNotZero]);
            SetLength(FNames,3);
            FNames[0] := 'MasterKey1';
            FNames[1] := 'MasterKey2';
            FNames[2] := 'MasterKey3';
            TableMeta.CreateMultiFieldIndex('MasterKeyIdx1', FNames, [iaUnique, iaNotZero]);
          finally
            TableMeta.Free;
          end;
        end;
        if Names.IndexOf('FKTestTableSub') < 0 then
        begin
          DBAPI.CreateTable('FKTestTableSub');
          TableMeta := DBAPI.GetApiObjectFromEntity('FKTestTableSub', APITableMetadata) as TMemAPITableMetadata;
          try
            //Fields in different order in tables, for checking.
            TableMeta.CreateField('ReferringField1', ftInteger);
            TableMeta.CreateField('ReferringField3', ftGuid);
            TableMeta.CreateField('ReferringField2', ftUnicodeString);
            SetLength(FNames, 2);
            FNames[0] := 'ReferringField1';
            FNames[1] := 'ReferringField2';
            TableMeta.CreateMultiFieldIndex('ReferringIdx2', FNames, [iaNotZero]);
            FNames[0] := 'ReferringField3';
            TableMeta.CreateMultiFieldIndex('ReferringIdx3', FNames, [iaNotZero]);
            TableMeta.CreateIndex('ExtraIndex', 'ReferringField1', []);
            SetLength(FNames,3);
            FNames[0] := 'ReferringField1';
            FNames[1] := 'ReferringField2';
            FNames[2] := 'ReferringField3';
            TableMeta.CreateMultiFieldIndex('ReferringIdx1', FNames, [iaNotZero]);
          finally
            TableMeta.Free;
          end;
        end;
      finally
        Names.Free;
      end;
    finally
      DBAPI.Free;
    end;
  end;

  procedure CreateFKeysInTransaction;
  var
    DBAPI: TMemAPIDatabase;
    FKMeta: TMemAPIForeignKey;
    Names: TStringList;

  begin
    DBAPI := Trans.GetAPI;
    try
      Names := DBAPI.GetEntityNames;
      try
        if Names.IndexOf('FKTest1') < 0 then
        begin
          DBAPI.CreateForeignKey('FKTest1');
          FKMeta := DBAPI.GetApiObjectFromEntity('FKTest1', APIForeignKey) as TMemAPIForeignKey;
          try
            FKMeta.SetReferencedParent('FKTestTableMaster','MasterKeyIdx1');
            FKMeta.SetReferencingChild('FKTestTableSub', 'ReferringIdx1');
          finally
            FKMeta.Free;
          end;
        end;
      finally
        Names.Free;
      end;
    finally
      DBAPI.Free;
    end;
  end;

  procedure AddMasterVal(i: integer);
  var
    TableData: TMemAPITableData;
    Data: TMemDbFieldDataRec;
    DBAPI: TMemAPIDatabase;

  begin
    ClearUninitRec(Data);
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetApiObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := i;
        TableData.WriteField('MasterKey1', Data);
        Data.FieldType := ftUnicodeString;
        Data.sVal := IntToStr(i);
        TableData.WriteField('MasterKey2',Data);
        Data.FieldType := ftGuid;
        FillChar(Data.gVal, sizeof(Data.gVal),0);
        Data.gVal.D3 := i;
        TableData.WriteField('MasterKey3', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
  end;

  procedure AddSubVal(i: integer);
  var
    TableData: TMemAPITableData;
    Data: TMemDbFieldDataRec;
    DBAPI: TMemAPIDatabase;

  begin
    ClearUninitRec(Data);
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableSub', APITableData) as TMemAPITableData;
      try
        TableData.Append;
        Data.FieldType := ftInteger;
        Data.i32Val := i;
        TableData.WriteField('ReferringField1', Data);
        Data.FieldType := ftUnicodeString;
        Data.sVal := IntToStr(i);
        TableData.WriteField('ReferringField2',Data);
        Data.FieldType := ftGuid;
        FillChar(Data.gVal, sizeof(Data.gVal),0);
        Data.gVal.D3 := i;
        TableData.WriteField('ReferringField3', Data);
        TableData.Post;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
  end;


  procedure AddMasterUnique;
  begin
    AddMasterVal(LIMIT_CUBEROOT + 1);
  end;

  procedure DelMasterVal(i: integer);
  var
    TableData: TMemAPITableData;
    DataRecs: TMemDbFieldDataRecs;
    DBAPI: TMemAPIDatabase;

  begin
    DBAPI := Trans.GetAPI;
    try
      TableData := DBAPI.GetAPIObjectFromEntity('FKTestTableMaster', APITableData) as TMemAPITableData;
      try
        SetLength(DataRecs, 3);
        //TODO - Does the SetLength memset everything to zero?
        DataRecs[0].FieldType := ftInteger;
        DataRecs[1].FieldType := ftUnicodeString;
        DataRecs[2].FieldType := ftGuid;
        DataRecs[0].i32Val := i;
        DataRecs[1].sVal := IntToStr(i);
        FillChar(DataRecs[2].gVal, sizeof(DataRecs[2].gVal), 0);
        DataRecs[2].gVal.D3 := i;
        TableData.FindByMultiFieldIndex('MasterKeyIdx1', DataRecs);
        TableData.Delete;
      finally
        TableData.Free;
      end;
    finally
      DBAPI.Free;
    end;
  end;

  procedure RemoveMasterUnique;
  begin
    DelMasterVal(LIMIT_CUBEROOT + 1);
  end;

  procedure AddMasterDup;
  begin
    AddMasterVal(5);
  end;

  procedure RemoveMasterDup;
  begin
    DelMasterVal(5);
  end;

  procedure AddSubPresent;
  begin
    AddSubVal(5);
  end;

  procedure AddSubNewUnique;
  begin
    AddSubVal(LIMIT_CUBEROOT + 1);
  end;

  procedure AddSubUtterlyUnique;
  begin
    AddSubVal(LIMIT_CUBEROOT + 2);
  end;

begin
  ResetClick(Sender);
  try
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      CreateTablesInTransaction;
      CreateFKeysInTransaction;
      Trans.CommitAndFree;
    except
      Trans.RollbackAndFree;
      raise;
    end;
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      PopulateRowsInTransaction;
      Trans.CommitAndFree;
    except
      Trans.RollbackAndFree;
      raise;
    end;
    LogTimeIncr('1: Foreign key MF test (Add keys before data) OK.');
  except
    on E: Exception do
    begin
      LogTimeIncr('1: Foreign key test (Add keys before data) failed:' + E.Message);
      raise;
    end;
  end;

  ResetClick(Sender);
  try
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      CreateTablesInTransaction;
      Trans.CommitAndFree;
    except
      Trans.RollbackAndFree;
      raise;
    end;
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      PopulateRowsInTransaction;
      CreateFKeysInTransaction;
      Trans.CommitAndFree;
    except
      Trans.RollbackAndFree;
      raise;
    end;
    LogTimeIncr('2: Foreign key MF test (Add data before keys) OK.');
  except
    on E: Exception do
    begin
      LogTimeIncr('2: Foreign key test (Add data before keys) failed:' + E.Message);
      raise;
    end;
  end;

  //3. Add item in referred, unique from all others. Expect OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    AddMasterUnique;
    Trans.CommitAndFree;
    LogTimeIncr('3. Added new unique row to master table OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('3. Added new unique row to master table failed: ' + E.Message);
      raise;
    end;
  end;

  //4. Remove new unique item. Expect OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    RemoveMasterUnique;
    Trans.CommitAndFree;
    LogTimeIncr('4. Removed new unique row from master table OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('4. Removed new unique row from master table failed:' + E.Message);
      raise;
    end;
  end;

  //5. Add item in referred, already present, expect fail.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  Pass := false;
  try
    AddMasterDup;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('5. Add duplicate item to master table foreign key Failed.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('5. Add duplicate item to master table foreign key OK.')
      end
      else
      begin
        LogTimeIncr('5. Add duplicate item to master table foreign key Failed: ' + E.Message);
        raise;
      end;
    end;
  end;

  //6. Re-add new unique item, Expect OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    AddMasterUnique;
    Trans.CommitAndFree;
    LogTimeIncr('6. Re add unique item to master table OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('6. Re add unique item to master table failed:' + E.Message);
      raise;
    end;
  end;

  //7. Remove item in referred, already present, expect FK fail.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  Pass := false;
  try
    RemoveMasterDup;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('7. Remove item in master required by FK failed.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('7. Remove item in master required by FK OK.')
      end
      else
      begin
        LogTimeIncr('7. Remove item in master required by FK failed:' + E.Message);
        raise;
      end;
    end;
  end;

  //8. Add item in referring same as already present, expect OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    AddSubPresent;
    Trans.CommitAndFree;
    LogTimeIncr('8. Add duplicate item in referring OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('8. Add duplicate item in referring failed:' + E.Message);
      raise;
    end;
  end;

  //9. Add item in referring same as new unique, expect OK.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    AddSubNewUnique;
    Trans.CommitAndFree;
    LogTimeIncr('9. Add new item in referring, same as new master val OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('9. Add new item in referring, same as new master val failed:' + E.Message);
      raise;
    end;
  end;

  //10. Add item in referring diff from all in master, expect fail.
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  Pass := false;
  try
    AddSubUtterlyUnique;
    Pass := true;
    Trans.CommitAndFree;
    LogFail('10. Add new item in referring, master key not present Failed.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      if Pass then
      begin
        LogTimeIncr('10. Add new item in referring, master key not present OK.')
      end
      else
      begin
        LogTimeIncr('10. Add new item in referring, master key not present Failed: '+ E.Message);
        raise;
      end;
    end;
  end;
end;

procedure TMainForm.MFIndexTestClick(Sender: TObject);
var
  Trans:TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TblMeta: TMemAPITableMetadata;
  TblData: TMemAPITableData;
  i: integer;
  Data: TMemDbFieldDataRec;
  DataRecs: TMemDbFieldDataRecs;
  IndexedFields: TMDBFieldNames;
  Ret, Pass: boolean;
  //Find near tests.
  h, l, Got, PosLow, PosHigh, Below, Above: integer;
  FirstFail: string;

  procedure NearFail(const Msg: string);
  begin
    if Pass then
      FirstFail := Msg;
    Pass := false;
  end;

begin
  ClearUninitRec(Data);
  ResetClick(Sender);
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      DBAPI.CreateTable('Test table');
      TblMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
      try
        TblMeta.CreateField('U64', ftUint64);
        TblMeta.CreateField('IntLo', ftInteger);
        TblMeta.CreateField('IntHi', ftInteger);
        TblMeta.CreateField('String', ftUnicodeString);
        TblMeta.CreateIndex('I64', 'U64', [iaUnique, iaNotZero]);
        SetLength(IndexedFields, 2);
        IndexedFields[0] := 'IntHi';
        IndexedFields[1] := 'IntLo';
        TblMeta.CreateMultiFieldIndex('IntComp', IndexedFields, [iaUnique, iaNotZero]);
      finally
        TblMeta.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('MF Indexes, table setup failed.: ' + E.Message);
      raise;
    end;
  end;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        ClearUninitRec(Data);
        for i := 1 to LIMIT do
        begin
          TblData.Append;
          Data.FieldType := ftInteger;
          Data.i32Val := i mod 10;
          TblData.WriteField('IntLo', Data);
          Data.i32Val := i div 10;
          TblData.WriteField('IntHi', Data);
          Data.FieldType := ftUInt64;
          Data.u64Val := i;
          TblData.WriteField('U64', Data);
          Data.FieldType := ftUnicodeString;
          Data.sVal := IntToStr(i);
          TblData.WriteField('String', Data);
          TblData.Post;
        end;
      finally
        TblData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('MF Indexes, table populate OK');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('MF Indexes, table populate failed.: ' + E.Message);
      raise;
    end;
  end;
  //Check basic indexing traversal.
  Pass := true;
  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        i := 1;
        Ret := TblData.Locate(ptFirst, 'I64');
        while Ret do
        begin
          TblData.ReadField('U64', Data);
          if Data.u64Val <> i then
            Pass := false;
          TblData.ReadField('IntHi', Data);
          if Data.i32Val <> i div 10 then
            Pass := false;
          TblData.ReadField('IntLo', Data);
          if Data.i32Val <> i mod 10 then
            Pass := false;
          Ret := TblData.Locate(ptNext, 'I64');
          Inc(i);
        end;
        Assert(i = Succ(Limit));
        i := 1;
        Ret := TblData.Locate(ptFirst, 'IntComp');
        while Ret do
        begin
          TblData.ReadField('U64', Data);
          if Data.u64Val <> i then
            Pass := false;
          TblData.ReadField('IntHi', Data);
          if Data.i32Val <> i div 10 then
            Pass := false;
          TblData.ReadField('IntLo', Data);
          if Data.i32Val <> i mod 10 then
            Pass := false;
          Ret := TblData.Locate(ptNext, 'IntComp');
          Inc(i);
        end;
        Assert(i = Succ(Limit));
      finally
        TblData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    if Pass then
    begin
      LogTimeIncr('MF Indexes, traversal OK.')
    end
    else
    begin
      LogFail('MF Indexes, traversal Failed.')
    end;
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('MF Indexes, traversal failed.: ' + E.Message);
      raise;
    end;
  end;
  //Check couple of random index find. examples.
  Pass := true;
  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        i := 1;
        SetLength(DataRecs, 2);
        while i <= LIMIT do
        begin
          DataRecs[0].FieldType := ftInteger;
          DataRecs[0].i32Val := i div 10; //First field is IntHi.
          DataRecs[1].FieldType := ftInteger;
          DataRecs[1].i32Val := i mod 10; //Second field is IntLo.
          Ret := TblData.FindByMultiFieldIndex('IntComp', DataRecs);
          if not Ret then
            Pass := false;
          TblData.ReadField('U64', Data);
          if (Data.FieldType <> ftUint64) or (Data.u64Val <> i) then
            Pass := false;
          Inc(i, 3); //Would pick a random number, but I like repeatable tests.
        end;
      finally
        TblData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    if Pass then
    begin
      LogTimeIncr('MF Indexes, find OK.')
    end
    else
    begin
      LogFail('MF Indexes, find Failed.')
    end;
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('MF Indexes, find failed.: ' + E.Message);
      raise;
    end;
  end;
  //Find near (inexact) on the multi field index.
  //Rows are i = 1..LIMIT with (IntHi, IntLo) = (i div 10, i mod 10), so the
  //index order is the order of i, and (h, l) with l in 0..9 is i = 10h + l.
  //IntLo = -1 sorts between 10h - 1 and 10h, and IntLo = 10 between 10h + 9
  //and 10h + 10: the "partial key" use, with a sentinel in the last field.
  //Results must be one of the neighbouring rows that exist, and one step
  //Next from below must reach the upper neighbour.
  Pass := true;
  FirstFail := '';
  Trans := FSession.StartTransaction(RMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
      try
        SetLength(DataRecs, 2);
        for h := -1 to (LIMIT div 10) + 1 do
          for l := -1 to 10 do
          begin
            if l = -1 then
            begin
              PosLow := 10 * h - 1;
              PosHigh := 10 * h;
            end
            else if l = 10 then
            begin
              PosLow := 10 * h + 9;
              PosHigh := 10 * h + 10;
            end
            else
            begin
              PosLow := 10 * h + l;
              PosHigh := PosLow;
            end;
            //Neighbours that exist (0 = none).
            Below := PosLow;
            if Below > LIMIT then
              Below := LIMIT;
            if Below < 1 then
              Below := 0;
            Above := PosHigh;
            if Above < 1 then
              Above := 1;
            if Above > LIMIT then
              Above := 0;

            DataRecs[0].FieldType := ftInteger;
            DataRecs[0].i32Val := h; //IntHi
            DataRecs[1].FieldType := ftInteger;
            DataRecs[1].i32Val := l; //IntLo
            Ret := TblData.FindNearByMultiFieldIndex('IntComp', DataRecs);
            if Ret <> TblData.RowSelected then
              NearFail('Return value does not agree with row selection: ('
                + IntToStr(h) + ', ' + IntToStr(l) + ')')
            else if not Ret then
              NearFail('Nothing found near (' + IntToStr(h) + ', ' + IntToStr(l) + ')')
            else
            begin
              TblData.ReadField('U64', Data);
              Got := Integer(Data.u64Val);
              if ((Below = 0) or (Got <> Below)) and ((Above = 0) or (Got <> Above)) then
                NearFail('Near (' + IntToStr(h) + ', ' + IntToStr(l) + ') found '
                  + IntToStr(Got))
              else if (Got <> Above) and (Above <> 0) then
              begin
                if not TblData.Locate(ptNext, 'IntComp') then
                  NearFail('Next after near (' + IntToStr(h) + ', ' + IntToStr(l)
                    + ') found nothing')
                else
                begin
                  TblData.ReadField('U64', Data);
                  if Integer(Data.u64Val) <> Above then
                    NearFail('Next after near (' + IntToStr(h) + ', ' + IntToStr(l)
                      + ') found ' + IntToStr(Integer(Data.u64Val)));
                end;
              end;
            end;
          end;
      finally
        TblData.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    if Pass then
      LogTimeIncr('MF Indexes, find near OK.')
    else
      LogFail('MF Indexes, find near failed: ' + FirstFail);
  except
    on E:Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('MF Indexes, find near failed.: ' + E.Message);
      raise;
    end;
  end;
  //Check index Nonzero constraint, and unique constraints.
  Pass := false;
  for i := 0 to 1 do
  begin
    if LIMIT > 77 then
    begin
      Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
      try
        DBAPI := Trans.GetAPI;
        try
          TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
          try
            SetLength(DataRecs, 2);
            DataRecs[0].FieldType := ftInteger;
            DataRecs[0].i32Val := 7;
            DataRecs[1].FieldType := ftInteger;
            DataRecs[1].i32Val := 4;
            Ret := TblData.FindByMultiFieldIndex('IntComp', DataRecs);
            if not Ret then
              raise EMemDBTestException.Create('Expected find op to work.');
            Data := DataRecs[0];
            if i = 0 then
              Data.i32Val := 0
            else
              Data.i32Val := 7;
            TblData.WriteField('IntLo', Data);
            TblData.WriteField('IntHi', Data);
            TblData.Post;
          finally
            TblData.Free;
          end;
        finally
          DBAPI.Free;
        end;
        Pass := true;
        Trans.CommitAndFree;
        LogFail('MF Index constraints failed.');
      except
        on E:Exception do
        begin
          Trans.RollbackAndFree;
          if Pass then
          begin
            LogTimeIncr('MF Indexes, constraints: (' + E.Message +'): OK')
          end
          else
          begin
            LogTimeIncr('MF Indexes, constraints: (' + E.Message +'): failed.');
            raise;
          end;
        end;
      end;
    end
    else
      LogSkip('MF indexes: WARNING. Skipped test, set LIMIT to a higher value (78+).');
  end;
end;

type
  TRRThread = class(TThread)
    FSession: TMemDBSession;
    WaitHandle: TEvent;
    RMode: TMDBAccessMode;
    Iso: TMDBIsolationLevel;
    EntireTablePerTrans: boolean;
    procedure Execute; override;
  end;

procedure TRRThread.Execute;
var
  i, LimI: integer;
  j, LimJ: integer;
  idx: integer;
  T: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TblData:TMemAPITableData;
  DataRec: TMemDbFieldDataRec;
begin
  ClearUninitRec(DataRec);
  WaitHandle.WaitFor(INFINITE);
  if self.EntireTablePerTrans then
  begin
    LimI := 1;
    LimJ := LIMIT
  end
  else
  begin
    LimI := LIMIT;
    LimJ := 1;
  end;
  for i := 1 to LimI do
  begin
    T := FSession.StartTransaction(RMode, amLazyWrite, Iso);
    try
      DBAPI := T.GetAPI;
      try
        TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
        try
          for j := 1 to LimJ do
          begin
            DataRec.FieldType := ftInteger;
            if LimJ =1 then
              idx := Succ(Random(LIMIT))
            else
              idx := j;
            DataRec.i32Val := idx;

            TblData.FindByIndex('IntField1Idx', DataRec);
            TblData.ReadField('IntField1', DataRec);
            Assert(DataRec.i32Val = idx);
            TblData.ReadField('IntField2', DataRec);
            Assert(DataRec.i32Val + idx = Succ(LIMIT));
            TblData.ReadField('StringField1', DataRec);
            Assert(DataRec.sVal = IntToStr(idx));
            TblData.ReadField('StringField2', DataRec);
            Assert(DataRec.sVal = IntToStr(Succ(LIMIT - idx)));
          end;
        finally
          TblData.Free;
        end;
      finally
        DBAPI.Free;
      end;
    finally
      T.RollbackAndFree;
    end;
  end;
end;

//Basic check to ensure that can start multi read transactions
//in parallel, that cursors don't interfere, that references
//get cleared down correctly etc.
procedure TMainForm.MultiRRTrans(Sender: TObject);

  procedure BlastRR(EntireTable: boolean);
  var
    Evt: TEvent;
    Threads: array [0..THREADS_CONCURRENT] of TRRThread;
    i: integer;
  begin
    Evt := TEvent.Create(nil, true, false, '');
    try
      for i := 0 to THREADS_CONCURRENT do
      begin
        Threads[i] := TRRThread.Create(true);
        Threads[i].WaitHandle := Evt;
        Threads[i].RMode := self.RMode;
        Threads[i].Iso := self.Iso;
        Threads[i].EntireTablePerTrans := EntireTable;
        Threads[i].FSession := MainForm.FSession;
        Threads[i].Resume;
      end;
      Evt.SetEvent;
      for i := 0 to THREADS_CONCURRENT do
        with Threads[i] do
        begin
          WaitFor;
          Free;
        end;
    finally
      Evt.Free;
    end;
    if EntireTable then
      LogTimeIncr('Multi RR test run OK (entire table per transaction)')
    else
      LogTimeIncr('Multi RR test run OK (one row per transaction)')
  end;

  procedure SetupRR;
  var
    T: TMemDBTransaction;
    DBAPI: TMemAPIDatabase;
    TblMeta: TMemAPITableMetadata;
    TblData: TMemAPITableData;
    i: integer;
    DataRec: TMemDbFieldDataRec;
  begin
    ClearUninitRec(DataRec);
    ResetClick(Sender);
    T := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := T.GetAPI;
      try
        DBAPI.CreateTable('Test table');
        TblMeta := DBAPI.GetAPIObjectFromEntity('Test table', APITableMetadata) as TMemAPITableMetadata;
        try
          TblMeta.CreateField('IntField1', ftInteger);
          TblMeta.CreateField('StringField1', ftUnicodeString);
          TblMeta.CreateIndex('IntField1Idx', 'IntField1', []);
          TblMeta.CreateIndex('StringField1Idx', 'StringField1', []);
          TblMeta.CreateField('IntField2', ftInteger);
          TblMeta.CreateField('StringField2', ftUnicodeString);
          TblMeta.CreateIndex('IntField2Idx', 'IntField2', []);
          TblMeta.CreateIndex('StringField2Idx', 'StringField2', []);
        finally
          TblMeta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      T.CommitAndFree;
      LogTimeIncr('Multi RR test setup table.');
    except
      on E: Exception do
      begin
        T.RollbackAndFree;
        LogTimeIncr('Multi RR test failed (1): ' + E.Message);
        raise;
      end;
    end;
    T := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := T.GetAPI;
      try
        TblData := DBAPI.GetAPIObjectFromEntity('Test table', APITableData) as TMemAPITableData;
        try
          for i := 1 to LIMIT do
          begin
            TblData.Append;
            DataRec.FieldType := ftInteger;
            DataRec.i32Val := i;
            TblData.WriteField('IntField1', DataRec);
            DataRec.i32Val := Succ(LIMIT - i);
            TblData.WriteField('IntField2', DataRec);
            DataRec.FieldType := ftUnicodeString;
            DataRec.sVal := IntToStr(i);
            TblData.WriteField('StringField1', DataRec);
            DataRec.sVal := IntToStr(Succ(LIMIT-i));
            TblData.WriteField('StringField2', DataRec);
            TblData.Post
          end;
        finally
          TblData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      T.CommitAndFree;
      LogTimeIncr('Multi RR test filled data.');
    except
      on E: Exception do
      begin
        T.RollbackAndFree;
        LogTimeIncr('Multi RR test failed (2): ' + E.Message);
        raise;
      end;
    end;
    LogTimeIncr('Multi RR test setup OK');
  end;

begin
  SetupRR;
  BlastRR(true);
  BlastRR(false);
end;

procedure TMainForm.MultiTransClick(Sender: TObject);
begin
  MultiRRTrans(Sender);
end;

procedure TMainForm.OOMemoryClick(Sender: TObject);
const
  OO_BATCH = 8192;
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TableMeta: TMemAPITableMetadata;
  TableData: TMemAPiTableData;

  procedure SetupTable;
  begin
    Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        DBAPI.CreateTable('ExhaustMemTbl');
        TableMeta := DBAPI.GetAPIObjectFromEntity('ExhaustMemTbl', APITableMetadata) as TMemAPITableMetadata;
        try
          TableMeta.CreateField('Field1', ftInteger);
          TableMeta.CreateField('Field2', ftInteger);
          TableMeta.CreateField('Field3', ftInteger);
          TableMeta.CreateField('Field4', ftInteger);
          TableMeta.CreateIndex('Index1', 'Field1', []);
          TableMeta.CreateIndex('Index2', 'Field2', []);
          TableMeta.CreateIndex('Index3', 'Field3', []);
          TableMeta.CreateIndex('Index4', 'Field4', []);
        finally
          TableMeta.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogTimeIncr('Created Exhaust memory table OK.');
    except
      on E: Exception do
      begin
        Trans.RollbackAndFree;
        LogTimeIncr('Exhaust memory table, create failed: ' + E.Message);
        raise;
      end;
    end;
  end;

  procedure SlowFill;
  var
    Iter, i: integer;
    DataRec: TMemDbFieldDataRec;
  begin
    ClearUninitRec(DataRec);
    Iter := 0;
    while true do
    begin
      //Flush buffers Tx write so that out of memory can't
      //wipe out the journal thread whilst we are working.
      Trans := FSession.StartTransaction(WMode, amFlushBuffers, Iso);
      try
        DBAPI := Trans.GetAPI;
        try
          TableData := DBAPI.GetAPIObjectFromEntity('ExhaustMemTbl', APITableData) as TMemAPITableData;
          try
            for i  := 0 to Pred(OO_BATCH) do
            begin
              DataRec.FieldType := ftInteger;
              DataRec.i32Val := (OO_BATCH * Iter) + i;
              TableData.Append;
              TableData.WriteField('Field1', DataRec);
              Inc(DataRec.i32Val);
              TableData.WriteField('Field2', DataRec);
              Inc(DataRec.i32Val);
              TableData.WriteField('Field3', DataRec);
              Inc(DataRec.i32Val);
              TableData.WriteField('Field4', DataRec);
              TableData.Post;
            end;
          finally
            TableData.Free;
          end;
        finally
          DBAPI.Free;
        end;
        Trans.CommitAndFree;
        Inc(Iter);
      except
       on E: EOutOfMemory do
       begin
        Trans.RollbackAndFree;
        exit;
       end;
       on E: Exception do
       begin
         Trans.RollbackAndFree;
         LogtimeIncr('Exhaust memory table fill unexpected failed: ' + E.Message);
         raise;
       end;
      end;
    end;
  end;

  procedure BigRowDelete;
  begin
    //Flush buffers Tx write so that out of memory can't
    //wipe out the journal thread whilst we are working.
    Trans := FSession.StartTransaction(WMode, amFlushBuffers, Iso);
    try
      DBAPI := Trans.GetAPI;
      try
        TableData := DBAPI.GetAPIObjectFromEntity('ExhaustMemTbl', APITableData) as TMemAPITableData;
        try
          TableData.Locate(ptFirst, '');
          while TableData.RowSelected do
            TableData.Delete(true);
        finally
          TableData.Free;
        end;
      finally
        DBAPI.Free;
      end;
      Trans.CommitAndFree;
      LogtimeIncr('Exhaust memory delete all rows: amazingly, worked OK!!');
    except
     on E: EOutOfMemory do
     begin
      Trans.RollbackAndFree(true);
      exit;
     end;
     on E: Exception do
     begin
       Trans.RollbackAndFree;
       LogtimeIncr('Exhaust memory table delete all rows unexpected failed: ' + E.Message);
       raise;
     end;
    end;
  end;

  procedure CarefulRowDelete;
  var
    BlocSize, BlocLeft, BlocDone: integer;
  begin
    BlocSize := 1;
    while true do
    begin
      BlocDone := 0;
      //Flush buffers Tx write so that out of memory can't
      //wipe out the journal thread whilst we are working.
      Trans := FSession.StartTransaction(WMode, amFlushBuffers, Iso);
      try
        DBAPI := Trans.GetAPI;
        try
          BlocLeft := BlocSize;
          TableData := DBAPI.GetAPIObjectFromEntity('ExhaustMemTbl', APITableData) as TMemAPITableData;
          try
            TableData.Locate(ptFirst, '');
            while (BlocLeft > 0) and TableData.RowSelected do
            begin
              TableData.Delete;
              Dec(BlocLeft);
              Inc(BlocDone);
            end;
          finally
            TableData.Free;
          end;
        finally
          DBAPI.Free;
          DBAPI := nil;
        end;
        Trans.CommitAndFree;
        //No exception, so deleted everything we wanted to if BlocDone = 0
        if BlocDone = 0 then
          exit;
        //Else, try to delete more if we can.
        if BlocSize < (OO_BATCH div 2) then
          BlocSize := BlocSize * 2
        else
          BlocSize := (BlocSize * 5) div 4;
      except
        on E: Exception do
        begin
          if Assigned(DBAPI) then
            DBAPI.Free;
          Trans.RollbackAndFree((E is EOutOfMemory) or (E is EThread));
          //OK, did not manage to do what we wanted. Try a smaller Block?
          if not ((E is EOutOfMemory) or (E is EThread)) then
          begin
            LogtimeIncr('Exhaust memory careful row delete unexpected failed: ' + E.Message);
            raise;
          end
          else
          begin
            if BlocSize > 1 then
              BlocSize := BlocSize div 2
            else
            begin
              //Already trying to do stuff at smallest possible block size,
              //still failed. Re-throw.
              LogtimeIncr('Exhaust memory test stymied by fragmentation: ' + E.Message);
              raise;
            end;
          end;
        end;
      end;
    end;
  end;

begin
  if sizeof(Pointer) > 4 then
  begin
    LogSkip('Don''t run this on > 32 bit process (machine will grind to a halt).');
    exit;
  end;
  LogtimeIncr('Exhaust memory test. (this may take a moment).');
  Application.ProcessMessages;
  ResetClick(Sender);

  //First up (obvious), create the table.
  SetupTable;

  //Second up, slowly fill it in batches of 1k until we run out of ram,
  //so we have about enough ram to modify 1024 rows.
  SlowFill;

  //Now try to delete all the rows individually in the table (expect failure).
  BigRowDelete;

  //Now slowly back the table out a few rows at a time.
  CarefulRowDelete;
  LogtimeIncr('Exhaust memory test OK!');
end;

procedure TMainForm.ResetClick(Sender: TObject);
var
  Trans: TMemDBTransaction;
  DBAPI: TMemAPIDatabase;
  TestAPI: TMemDBTransactedAPI;
  Strings: TStringList;
  i: integer;
begin
  FTimeStamp := Now;
  Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
  try
    DBAPI := Trans.GetAPI;
    try
      Strings := DBAPI.GetEntityNames;
      try
        //Delete the foreign keys first.
        for i := 0 to Pred(Strings.Count) do
        begin
          TestAPI := DBAPI.GetAPIObjectFromEntity(Strings[i], APIForeignKey);
          if Assigned(TestAPI) then
          begin
            TestAPI.Free;
            DBAPI.DeleteTableOrKey(Strings[i]);
            LogTimeIncr('Reset deleted: ' + Strings[i]);
          end;
        end;
        //And now the tables.
        for i := 0 to Pred(Strings.Count) do
        begin
          TestAPI := DBAPI.GetAPIObjectFromEntity(Strings[i], APITableMetadata);
          if Assigned(TestAPI) then
          begin
            TestAPI.Free;
            DBAPI.DeleteTableOrKey(Strings[i]);
            LogTimeIncr('Reset deleted: ' + Strings[i]);
          end;
        end;
      finally
        Strings.Free;
      end;
    finally
      DBAPI.Free;
    end;
    Trans.CommitAndFree;
    LogTimeIncr('Reset state OK.');
  except
    on E: Exception do
    begin
      Trans.RollbackAndFree;
      LogTimeIncr('Reset state failed.');
      raise;
    end;
  end;
end;

procedure TMainForm.RModeComboChange(Sender: TObject);
var
  Item: TListBoxItem;
begin
  Item := RModeCombo.Selected;
  RMode := TMDBAccessMode(Item.Tag);
end;

procedure TMainForm.WModeComboChange(Sender: TObject);
var
  Item: TListBoxItem;
begin
  Item := WModeCombo.Selected;
  WMode := TMDBAccessMode(Item.Tag);
end;

procedure TMainForm.IsoComboChange(Sender: TObject);
var
  Item: TListBoxItem;
begin
  Item := IsoCombo.Selected;
  Iso := TMDBIsolationLevel(Item.Tag);
end;

procedure TMainForm.SmallTransClick(Sender: TObject);
var
  idx: integer;
  Trans: TMemDBTransaction;
begin
  ResetClick(Sender);
  try
    for Idx := 0 to Pred(TRANS_LIMIT) do
    begin
      Trans := FSession.StartTransaction(WMode, amLazyWrite, Iso);
      try
        Trans.CommitAndFree;
      except
        on E: Exception do
        begin
          Trans.RollbackAndFree;
          raise;
        end;
      end;
    end;
    LogTimeIncr('Many small transactions OK');
  except
    on E: Exception do
    begin
      LogTimeIncr('Many small transactions failed: ' + E.Message);
      raise;
    end;
  end;
end;

procedure TMainForm.SqlTestBtnClick(Sender: TObject);
var
  StartOpts: TMemDBStartOptions;
begin
  FreeAndNil(FSession);
  FDB.StopDB;
  LogTimeIncr('DB stopped, SQL form will open it later.');

  SQLForm.SQLFrm.ShowModal;

  StartOpts := DefaultStartupOpts;
  StartOpts.RootLocation := DB_LOCATION;
  FDB.InitDB(StartOpts);
  LogTimeIncr('DB re-started...');
  FSession := FDB.StartSession;
  LogTimeIncr('Session running.');
end;

initialization
  DB_LOCATION := TPath.Combine(TPath.GetDocumentsPath, 'MemDB2');

  Randomize;
  LIMIT_CUBEROOT := Trunc(Math.Power(LIMIT, (1/3)));
  if LIMIT_CUBEROOT < 2 then
    LIMIT_CUBEROOT := 2;
end.
