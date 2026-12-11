program MemDB2Test;

uses
  FMX.Forms,
  MemDB2TestForm in 'MemDB2TestForm.pas' {MainForm},
  Trackables in '..\..\Tracking\Trackables.pas',
  MemDB2 in '..\MemDB2.pas',
  MemDB2Buffered in '..\MemDB2Buffered.pas',
  MemDB2Misc in '..\MemDB2Misc.pas',
  IndexedStore in '..\..\Indexed Store\IndexedStore.pas',
  BinaryTree in '..\..\Balanced Tree\BinaryTree.pas',
  DLList in '..\..\DLList\DLList.pas',
  MemDB2Indexing in '..\MemDB2Indexing.pas',
  MemDB2Streamable in '..\MemDB2Streamable.pas',
  MemDB2Journal in '..\MemDB2Journal.pas',
  DLThreadQueue in '..\..\WorkItems\DLThreadQueue.pas',
  MemDB2Api in '..\MemDB2Api.pas',
  BufferedFileStream in '..\..\CachedStream\BufferedFileStream.pas',
  Parallelizer in '..\..\Parallelizer\Parallelizer.pas',
  NullStream in '..\..\NullStream\NullStream.pas',
  LockAbstractions in '..\..\LockAbstractions\LockAbstractions.pas',
  SRWLockWrapper in '..\..\SRWLockWrapper\SRWLockWrapper.pas',
  TinyLock in '..\..\LockAbstractions\TinyLock.pas',
  RWWLock in '..\..\LockAbstractions\RWWLock.pas',
  MemDB2BufBase in '..\MemDB2BufBase.pas',
  Reffed in '..\..\Reffed\Reffed.pas',
  CoWTree in '..\..\CoWTree\CoWTree.pas',
  StripedLock in '..\..\LockAbstractions\StripedLock.pas',
  CRC32 in '..\..\CRC\CRC32.pas',
  PatchFreeMem in '..\..\PatchFreeMem\PatchFreeMem.pas',
  PComp in '..\..\PComp\PComp.pas',
  MemDB2ObjectCaches in '..\MemDB2ObjectCaches.pas',
  LSLCache in '..\..\LockedSList\LSLCache.pas',
  LockedSList in '..\..\LockedSList\LockedSList.pas',
  SQLForm in 'SQLForm.pas' {SQLFrm},
  MemDB2TestMisc in 'MemDB2TestMisc.pas',
  MemDB2SQLApi in '..\MemDB2SQLApi.pas',
  SQL92Data in '..\SQL92Grammar\SQL92Data.pas',
  SQL92Grammar_lexer in '..\SQL92Grammar\SQL92Grammar_lexer.pas',
  SQL92Grammar_parser in '..\SQL92Grammar\SQL92Grammar_parser.pas',
  SQL92Grammar_parser_debug in '..\SQL92Grammar\SQL92Grammar_parser_debug.pas',
  SQL92Nodes in '..\SQL92Grammar\SQL92Nodes.pas',
  YYSType_incl in '..\SQL92Grammar\YYSType_incl.pas',
  CommonNodes in '..\..\HTMLParser\CommonNodes.pas',
  lexlib_oo in '..\..\..\..\github\MCH-TPLY41\tply41a\lib_oo\lexlib_oo.pas',
  yacclib_oo in '..\..\..\..\github\MCH-TPLY41\tply41a\lib_oo\yacclib_oo.pas';

{$R *.res}

begin
  Application.Initialize;
  Application.CreateForm(TMainForm, MainForm);
  Application.CreateForm(TSQLFrm, SQLFrm);
  Application.Run;
end.
