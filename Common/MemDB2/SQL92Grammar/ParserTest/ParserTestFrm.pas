unit ParserTestFrm;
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
  FMX.StdCtrls, FMX.Layouts, FMX.Memo, FMX.TreeView, SQL92Nodes, FMX.Memo.Types,
  FMX.ScrollBox, FMX.Controls.Presentation;

type
  TForm1 = class(TForm)
    TestLexer: TButton;
    OutputMemo: TMemo;
    InputMemo: TMemo;
    OutputTree: TTreeView;
    MemoPanel: TPanel;
    InputPanel: TPanel;
    Splitter1: TSplitter;
    Splitter2: TSplitter;
    FromFileBtn: TButton;
    FromTxtBtn: TButton;
    procedure TestLexerClick(Sender: TObject);
    procedure FromFileBtnClick(Sender: TObject);
    procedure FromTxtBtnClick(Sender: TObject);
  private
    { Private declarations }
    procedure SQLNodesToView(Node: TSqlSynNode);
    procedure ParseAndPopulate(InStream: TStream);
  public
    { Public declarations }
  end;

var
  Form1: TForm1;

implementation

{$R *.fmx}

uses SQL92Grammar_lexer, lexlib_oo, SQL92Grammar_parser, MemDB2TestMisc;

procedure TForm1.SQLNodesToView(Node: TSqlSynNode);

  procedure AddNode(Node:TSqlSynNode; TreeParent: TTreeViewItem);
  var
    TNode: TTreeViewItem;
    CNode: TSqlSynNode;
  begin
    if Assigned(Node) then
    begin
      TNode := TTreeVIewItem.Create(OutputTree);
      TNode.Text := Node.AsText;
      if not Assigned(TreeParent) then
        OutputTree.AddObject(TNode)
      else
        TreeParent.AddObject(TNode);
      CNode := Node.FirstChild;
      while Assigned(CNode) do
      begin
        AddNode(CNode, TNode);
        CNode := CNode.NextSibling;
      end;
    end;
  end;

begin
  OutputTree.Clear;
  AddNode(Node, nil);
end;

procedure TForm1.ParseAndPopulate(InStream: TStream);
var
  P: SQL92GrammarParser;
  OutStream: TMemoryStream;
  Pos: int64;
  PRet: integer;
  TempList: TStringList;
  StartTime, EndTime: TDateTime;
begin
  P := SQL92GrammarParser.Create;
  try
    P.Lexer.yyinput := InStream;
    Pos := P.Lexer.yyinput.Position;
    P.Lexer.yyoutput := TMemoryStream.Create;
    StartTime := Now;
    PRet := P.WrappedParse;
    EndTime := Now;
    P.Lexer.yyoutput.Seek(0, soFromBeginning);
    OutputMemo.Lines.Clear;
    if (PRet = 0) then
    begin
      SQLNodesToView(P.ParseResult);
      OutputMemo.Lines.Add('Parse time: ' + ElapsedToTimeStr(EndTime - StartTime));
      OutputMemo.Lines.Add(P.ParseResult.TreeAsText);
      OutputMemo.Lines.Add('');
      TempList := TStringList.Create;
      try
        TempList.LoadFromStream(P.Lexer.yyoutput);
        OutputMemo.Lines.AddStrings(TempList);
      finally
        TempList.Free;
      end;
    end
    else
    begin
      OutputMemo.Lines.LoadFromStream(P.Lexer.yyoutput);
      OutputTree.Clear;
    end;
  finally
    P.Lexer.yyinput.Seek(Pos, soFromBeginning);
    P.Lexer.yyinput := nil;
    P.Free;
  end;
end;

procedure TForm1.FromFileBtnClick(Sender: TObject);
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
        InputMemo.Lines.LoadFromStream(FS);
        Fs.Seek(0, soFromBeginning);
        ParseAndPopulate(FS);
      finally
        FS.Free;
      end;
    end;
  finally
    OD.Free;
  end;
end;

procedure TForm1.FromTxtBtnClick(Sender: TObject);
var
  MS: TMemoryStream;
begin
  MS := TMemoryStream.Create;
  try
    InputMemo.Lines.SaveToStream(MS);
    MS.Seek(0, soFromBeginning);
    ParseAndPopulate(MS);
  finally
    MS.Free;
  end;
end;

procedure TForm1.TestLexerClick(Sender: TObject);
const
  TEST_STRING = ' "dblstring" ''single string'' N''NString'' B''0101001'' ' +
                ' X''FE44FE'' "DELIMITED" <> >= <= < > = || .. [ ] ( ) ' +
                'AND CONNECTION timestamp ViEW zone' ;
  TEST_LOCATION = 'C:\temp\silly_input.txt';

var
  ret: integer;
  SillyInput: System.Text;
  TestString: string;
  Lexer: SQL92GrammarLexer;
begin
  InputMemo.Lines.Clear;
  OutputMemo.Lines.Clear;
  OutputTree.Clear;
  TestString := TEST_STRING;
  System.assign(SillyInput, TEST_LOCATION);
  SetTextCodePage(SillyInput, 1252);
  rewrite(SillyInput);
  Write(SillyInput, TestString);
  System.close(SillyInput);

  Lexer := SQL92GrammarLexer.Create;
  try
    Lexer.yyinput := TFileStream.Create(TEST_LOCATION, fmOpenRead);
    repeat
      ret := Lexer.yylex;
      OutputMemo.Lines.Add('Got a token: ' + Lexer.TokenName(ret) + '(' + Lexer.yytext + ')');
    until ret = 0;
  finally
    Lexer.Free;
  end;
end;

end.
