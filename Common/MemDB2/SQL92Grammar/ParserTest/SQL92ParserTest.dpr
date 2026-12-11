program SQL92ParserTest;

uses
  FMX.Forms,
  ParserTestFrm in 'ParserTestFrm.pas' {Form1},
  SQL92Nodes in '..\SQL92Nodes.pas',
  Trackables in '..\..\..\Tracking\Trackables.pas',
  CommonNodes in '..\..\..\HTMLParser\CommonNodes.pas',
  SQL92Grammar_lexer in '..\SQL92Grammar_lexer.pas',
  DLList in '..\..\..\DLList\DLList.pas',
  BinaryTree in '..\..\..\Balanced Tree\BinaryTree.pas',
  SQL92Grammar_parser in '..\SQL92Grammar_parser.pas',
  SQL92Grammar_parser_debug in '..\SQL92Grammar_parser_debug.pas',
  YYSType_incl in '..\YYSType_incl.pas',
  LockAbstractions in '..\..\..\LockAbstractions\LockAbstractions.pas',
  SRWLockWrapper in '..\..\..\SRWLockWrapper\SRWLockWrapper.pas',
  SQL92Data in '..\SQL92Data.pas',
  Reffed in '..\..\..\Reffed\Reffed.pas',
  PComp in '..\..\..\PComp\PComp.pas',
  BufferedFileStream in '..\..\..\CachedStream\BufferedFileStream.pas',
  IndexedStore in '..\..\..\Indexed Store\IndexedStore.pas',
  Parallelizer in '..\..\..\Parallelizer\Parallelizer.pas',
  TinyLock in '..\..\..\LockAbstractions\TinyLock.pas',
  RWWLock in '..\..\..\LockAbstractions\RWWLock.pas',
  CoWTree in '..\..\..\CoWTree\CoWTree.pas',
  LockedSList in '..\..\..\LockedSList\LockedSList.pas',
  LSLCache in '..\..\..\LockedSList\LSLCache.pas',
  StripedLock in '..\..\..\LockAbstractions\StripedLock.pas',
  MemDB2 in '..\..\MemDB2.pas',
  MemDB2Api in '..\..\MemDB2Api.pas',
  MemDB2BufBase in '..\..\MemDB2BufBase.pas',
  MemDB2Buffered in '..\..\MemDB2Buffered.pas',
  MemDB2Indexing in '..\..\MemDB2Indexing.pas',
  MemDB2Journal in '..\..\MemDB2Journal.pas',
  MemDB2Misc in '..\..\MemDB2Misc.pas',
  MemDB2ObjectCaches in '..\..\MemDB2ObjectCaches.pas',
  MemDB2SQLApi in '..\..\MemDB2SQLApi.pas',
  MemDB2Streamable in '..\..\MemDB2Streamable.pas',
  MemDB2Utils in '..\..\MemDB2Utils.pas',
  DLThreadQueue in '..\..\..\WorkItems\DLThreadQueue.pas',
  NullStream in '..\..\..\NullStream\NullStream.pas',
  PatchFreeMem in '..\..\..\PatchFreeMem\PatchFreeMem.pas',
  MemDB2TestMisc in '..\..\Test\MemDB2TestMisc.pas',
  lexlib_oo in '..\..\..\..\..\github\MCH-TPLY41\tply41a\lib_oo\lexlib_oo.pas',
  yacclib_oo in '..\..\..\..\..\github\MCH-TPLY41\tply41a\lib_oo\yacclib_oo.pas';

{$R *.res}

begin
  Application.Initialize;
  Application.CreateForm(TForm1, Form1);
  Application.Run;
end.
