
(* lexical analyzer template (TP Lex V3.0), V1.0 3-2-91 AG  - MCH OO Mod 1*)

  (* global definitions: *)


unit SQL92Grammar_lexer;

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

uses LexLib_oo;



type
  SQL92GrammarLexer = class(TPLYLexer)
    public
      function yylex: integer; override;
      function BestIdentifierOrLiteral: integer;
      function TokenName(Token: integer): string;
  end;

implementation


  (* local definitions: *)


  uses SysUtils, SQL92Grammar_parser;


function SQL92GrammarLexer.yylex : Integer;

procedure yyaction ( yyruleno : Integer );

begin
  (* actions: *)
  case yyruleno of
  1:
                                               return(Ord(_UNION_JOIN)); { Two words, one token: see qualified_join in the .y }
  2:
                        return (BestIdentifierOrLiteral());
  3:
                        return(Ord(national_character_string_literal_start));
  4:
                        return(Ord(bit_string_literal_start));
  5:
                        return(Ord(string_literal_continuation));
  6:
                        return(Ord(hex_string_literal_start));
  7:
                        return(Ord(delimited_identifier));
  8:
                                             return(Ord(approximate_numeric_token));
  9:
                          return(Ord(exact_numeric_token));
  10:
                        return(Ord(unsigned_integer_token));
  11:
                        return(Ord(not_equals_operator));
  12:
                        return(Ord(greater_than_or_equals_operator));
  13:
                        return(Ord(less_than_or_equals_operator));
  14:
                        return(Ord(concatenation_operator));
  15:
                        return(Ord(double_period));
  16:
                        ; //Ignore space.
  17:
                        ; //Ignore tab.
  18:
                        ; //Ignore CR.
  19:
                        ; //Ignore LF.
  20:
                        return(Ord(double_quote));
  21:
                        return(Ord(percent));
  22:
                        return(Ord(ampersand));
  23:
                        return(Ord(quote));
  24:
                        return(Ord(left_paren));
  25:
                        return(Ord(right_paren));
  26:
                        return(Ord(left_bracket));
  27:
                        return(Ord(right_bracket));
  28:
                        return(Ord(asterisk));
  29:
                        return(Ord(plus_sign));
  30:
                        return(Ord(comma));
  31:
                        return(Ord(minus_sign));
  32:
                        return(Ord(period));
  33:
                        return(Ord(solidus));
  34:
                        return(Ord(colon));
  35:
                        return(Ord(semicolon));
  36:
                        return(Ord(less_than_operator));
  37:
                        return(Ord(equals_operator));
  38:
                        return(Ord(greater_than_operator));
  39:
                        return(Ord(question_mark));
  40:
                        return(Ord(underscore));
  41:
                        return(Ord(vertical_bar));
  42:
                        return(Ord(LEX_ERROR));

  end;
end(*yyaction*);

(* DFA table: *)

type YYTRec = record
                cc : set of AnsiChar;
                s  : Integer;
              end;

const

yynmarks   = 84;
yynmatches = 84;
yyntrans   = 126;
yynstates  = 66;

yyk : array [1..yynmarks] of Integer = (
  { 0: }
  { 1: }
  { 2: }
  2,
  42,
  { 3: }
  2,
  42,
  { 4: }
  2,
  42,
  { 5: }
  2,
  42,
  { 6: }
  23,
  42,
  { 7: }
  2,
  42,
  { 8: }
  20,
  42,
  { 9: }
  10,
  42,
  { 10: }
  32,
  42,
  { 11: }
  36,
  42,
  { 12: }
  38,
  42,
  { 13: }
  41,
  42,
  { 14: }
  16,
  42,
  { 15: }
  17,
  42,
  { 16: }
  18,
  42,
  { 17: }
  19,
  { 18: }
  21,
  42,
  { 19: }
  22,
  42,
  { 20: }
  24,
  42,
  { 21: }
  25,
  42,
  { 22: }
  26,
  42,
  { 23: }
  27,
  42,
  { 24: }
  28,
  42,
  { 25: }
  29,
  42,
  { 26: }
  30,
  42,
  { 27: }
  31,
  42,
  { 28: }
  33,
  42,
  { 29: }
  34,
  42,
  { 30: }
  35,
  42,
  { 31: }
  37,
  42,
  { 32: }
  39,
  42,
  { 33: }
  40,
  42,
  { 34: }
  42,
  { 35: }
  2,
  { 36: }
  2,
  { 37: }
  { 38: }
  { 39: }
  { 40: }
  5,
  { 41: }
  { 42: }
  { 43: }
  7,
  { 44: }
  10,
  { 45: }
  9,
  { 46: }
  { 47: }
  9,
  { 48: }
  15,
  { 49: }
  11,
  { 50: }
  13,
  { 51: }
  12,
  { 52: }
  14,
  { 53: }
  2,
  { 54: }
  3,
  { 55: }
  4,
  { 56: }
  6,
  { 57: }
  { 58: }
  8,
  { 59: }
  2,
  { 60: }
  2,
  { 61: }
  { 62: }
  { 63: }
  { 64: }
  { 65: }
  1
);

yym : array [1..yynmatches] of Integer = (
{ 0: }
{ 1: }
{ 2: }
  2,
  42,
{ 3: }
  2,
  42,
{ 4: }
  2,
  42,
{ 5: }
  2,
  42,
{ 6: }
  23,
  42,
{ 7: }
  2,
  42,
{ 8: }
  20,
  42,
{ 9: }
  10,
  42,
{ 10: }
  32,
  42,
{ 11: }
  36,
  42,
{ 12: }
  38,
  42,
{ 13: }
  41,
  42,
{ 14: }
  16,
  42,
{ 15: }
  17,
  42,
{ 16: }
  18,
  42,
{ 17: }
  19,
{ 18: }
  21,
  42,
{ 19: }
  22,
  42,
{ 20: }
  24,
  42,
{ 21: }
  25,
  42,
{ 22: }
  26,
  42,
{ 23: }
  27,
  42,
{ 24: }
  28,
  42,
{ 25: }
  29,
  42,
{ 26: }
  30,
  42,
{ 27: }
  31,
  42,
{ 28: }
  33,
  42,
{ 29: }
  34,
  42,
{ 30: }
  35,
  42,
{ 31: }
  37,
  42,
{ 32: }
  39,
  42,
{ 33: }
  40,
  42,
{ 34: }
  42,
{ 35: }
  2,
{ 36: }
  2,
{ 37: }
{ 38: }
{ 39: }
{ 40: }
  5,
{ 41: }
{ 42: }
{ 43: }
  7,
{ 44: }
  10,
{ 45: }
  9,
{ 46: }
{ 47: }
  9,
{ 48: }
  15,
{ 49: }
  11,
{ 50: }
  13,
{ 51: }
  12,
{ 52: }
  14,
{ 53: }
  2,
{ 54: }
  3,
{ 55: }
  4,
{ 56: }
  6,
{ 57: }
{ 58: }
  8,
{ 59: }
  2,
{ 60: }
  2,
{ 61: }
{ 62: }
{ 63: }
{ 64: }
{ 65: }
  1
);

yyt : array [1..yyntrans] of YYTrec = (
{ 0: }
  ( cc: [ #1..#8,#11,#12,#14..#31,'!','#','$','@','\',
            '^','`','{','}'..#255 ]; s: 34),
  ( cc: [ #9 ]; s: 15),
  ( cc: [ #10 ]; s: 17),
  ( cc: [ #13 ]; s: 16),
  ( cc: [ ' ' ]; s: 14),
  ( cc: [ '"' ]; s: 8),
  ( cc: [ '%' ]; s: 18),
  ( cc: [ '&' ]; s: 19),
  ( cc: [ '''' ]; s: 6),
  ( cc: [ '(' ]; s: 20),
  ( cc: [ ')' ]; s: 21),
  ( cc: [ '*' ]; s: 24),
  ( cc: [ '+' ]; s: 25),
  ( cc: [ ',' ]; s: 26),
  ( cc: [ '-' ]; s: 27),
  ( cc: [ '.' ]; s: 10),
  ( cc: [ '/' ]; s: 28),
  ( cc: [ '0'..'9' ]; s: 9),
  ( cc: [ ':' ]; s: 29),
  ( cc: [ ';' ]; s: 30),
  ( cc: [ '<' ]; s: 11),
  ( cc: [ '=' ]; s: 31),
  ( cc: [ '>' ]; s: 12),
  ( cc: [ '?' ]; s: 32),
  ( cc: [ 'A','C'..'M','O'..'T','V','W','Y','Z','a'..'t',
            'v'..'z' ]; s: 3),
  ( cc: [ 'B' ]; s: 5),
  ( cc: [ 'N' ]; s: 4),
  ( cc: [ 'U','u' ]; s: 2),
  ( cc: [ 'X' ]; s: 7),
  ( cc: [ '[' ]; s: 22),
  ( cc: [ ']' ]; s: 23),
  ( cc: [ '_' ]; s: 33),
  ( cc: [ '|' ]; s: 13),
{ 1: }
  ( cc: [ #1..#8,#11,#12,#14..#31,'!','#','$','@','\',
            '^','`','{','}'..#255 ]; s: 34),
  ( cc: [ #9 ]; s: 15),
  ( cc: [ #10 ]; s: 17),
  ( cc: [ #13 ]; s: 16),
  ( cc: [ ' ' ]; s: 14),
  ( cc: [ '"' ]; s: 8),
  ( cc: [ '%' ]; s: 18),
  ( cc: [ '&' ]; s: 19),
  ( cc: [ '''' ]; s: 6),
  ( cc: [ '(' ]; s: 20),
  ( cc: [ ')' ]; s: 21),
  ( cc: [ '*' ]; s: 24),
  ( cc: [ '+' ]; s: 25),
  ( cc: [ ',' ]; s: 26),
  ( cc: [ '-' ]; s: 27),
  ( cc: [ '.' ]; s: 10),
  ( cc: [ '/' ]; s: 28),
  ( cc: [ '0'..'9' ]; s: 9),
  ( cc: [ ':' ]; s: 29),
  ( cc: [ ';' ]; s: 30),
  ( cc: [ '<' ]; s: 11),
  ( cc: [ '=' ]; s: 31),
  ( cc: [ '>' ]; s: 12),
  ( cc: [ '?' ]; s: 32),
  ( cc: [ 'A','C'..'M','O'..'T','V','W','Y','Z','a'..'t',
            'v'..'z' ]; s: 3),
  ( cc: [ 'B' ]; s: 5),
  ( cc: [ 'N' ]; s: 4),
  ( cc: [ 'U','u' ]; s: 2),
  ( cc: [ 'X' ]; s: 7),
  ( cc: [ '[' ]; s: 22),
  ( cc: [ ']' ]; s: 23),
  ( cc: [ '_' ]; s: 33),
  ( cc: [ '|' ]; s: 13),
{ 2: }
  ( cc: [ '0'..'9','A'..'M','O'..'Z','_','a'..'m','o'..'z' ]; s: 36),
  ( cc: [ 'N','n' ]; s: 35),
{ 3: }
  ( cc: [ '0'..'9','A'..'Z','_','a'..'z' ]; s: 36),
{ 4: }
  ( cc: [ '''' ]; s: 37),
  ( cc: [ '0'..'9','A'..'Z','_','a'..'z' ]; s: 36),
{ 5: }
  ( cc: [ '''' ]; s: 38),
  ( cc: [ '0'..'9','A'..'Z','_','a'..'z' ]; s: 36),
{ 6: }
  ( cc: [ #1..'&','('..#255 ]; s: 39),
  ( cc: [ '''' ]; s: 40),
{ 7: }
  ( cc: [ '''' ]; s: 41),
  ( cc: [ '0'..'9','A'..'Z','_','a'..'z' ]; s: 36),
{ 8: }
  ( cc: [ #1..'!','#'..#255 ]; s: 42),
  ( cc: [ '"' ]; s: 43),
{ 9: }
  ( cc: [ '.' ]; s: 45),
  ( cc: [ '0'..'9' ]; s: 44),
  ( cc: [ 'E','e' ]; s: 46),
{ 10: }
  ( cc: [ '.' ]; s: 48),
  ( cc: [ '0'..'9' ]; s: 47),
{ 11: }
  ( cc: [ '=' ]; s: 50),
  ( cc: [ '>' ]; s: 49),
{ 12: }
  ( cc: [ '=' ]; s: 51),
{ 13: }
  ( cc: [ '|' ]; s: 52),
{ 14: }
{ 15: }
{ 16: }
{ 17: }
{ 18: }
{ 19: }
{ 20: }
{ 21: }
{ 22: }
{ 23: }
{ 24: }
{ 25: }
{ 26: }
{ 27: }
{ 28: }
{ 29: }
{ 30: }
{ 31: }
{ 32: }
{ 33: }
{ 34: }
{ 35: }
  ( cc: [ '0'..'9','A'..'H','J'..'Z','_','a'..'h','j'..'z' ]; s: 36),
  ( cc: [ 'I','i' ]; s: 53),
{ 36: }
  ( cc: [ '0'..'9','A'..'Z','_','a'..'z' ]; s: 36),
{ 37: }
  ( cc: [ #1..'&','('..#255 ]; s: 37),
  ( cc: [ '''' ]; s: 54),
{ 38: }
  ( cc: [ '''' ]; s: 55),
  ( cc: [ '0','1' ]; s: 38),
{ 39: }
  ( cc: [ #1..'&','('..#255 ]; s: 39),
  ( cc: [ '''' ]; s: 40),
{ 40: }
  ( cc: [ '''' ]; s: 39),
{ 41: }
  ( cc: [ '''' ]; s: 56),
  ( cc: [ '0'..'9','A'..'F','a'..'f' ]; s: 41),
{ 42: }
  ( cc: [ #1..'!','#'..#255 ]; s: 42),
  ( cc: [ '"' ]; s: 43),
{ 43: }
  ( cc: [ '"' ]; s: 42),
{ 44: }
  ( cc: [ '.' ]; s: 45),
  ( cc: [ '0'..'9' ]; s: 44),
  ( cc: [ 'E','e' ]; s: 46),
{ 45: }
  ( cc: [ '0'..'9' ]; s: 45),
  ( cc: [ 'E','e' ]; s: 46),
{ 46: }
  ( cc: [ '+','-' ]; s: 57),
  ( cc: [ '0'..'9' ]; s: 58),
{ 47: }
  ( cc: [ '0'..'9' ]; s: 47),
  ( cc: [ 'E','e' ]; s: 46),
{ 48: }
{ 49: }
{ 50: }
{ 51: }
{ 52: }
{ 53: }
  ( cc: [ '0'..'9','A'..'N','P'..'Z','_','a'..'n','p'..'z' ]; s: 36),
  ( cc: [ 'O','o' ]; s: 59),
{ 54: }
  ( cc: [ '''' ]; s: 37),
{ 55: }
{ 56: }
{ 57: }
  ( cc: [ '0'..'9' ]; s: 58),
{ 58: }
  ( cc: [ '0'..'9' ]; s: 58),
{ 59: }
  ( cc: [ '0'..'9','A'..'M','O'..'Z','_','a'..'m','o'..'z' ]; s: 36),
  ( cc: [ 'N','n' ]; s: 60),
{ 60: }
  ( cc: [ #9,#10,#13,' ' ]; s: 61),
  ( cc: [ '0'..'9','A'..'Z','_','a'..'z' ]; s: 36),
{ 61: }
  ( cc: [ #9,#10,#13,' ' ]; s: 61),
  ( cc: [ 'J','j' ]; s: 62),
{ 62: }
  ( cc: [ 'O','o' ]; s: 63),
{ 63: }
  ( cc: [ 'I','i' ]; s: 64),
{ 64: }
  ( cc: [ 'N','n' ]; s: 65)
{ 65: }
);

yykl : array [0..yynstates-1] of Integer = (
{ 0: } 1,
{ 1: } 1,
{ 2: } 1,
{ 3: } 3,
{ 4: } 5,
{ 5: } 7,
{ 6: } 9,
{ 7: } 11,
{ 8: } 13,
{ 9: } 15,
{ 10: } 17,
{ 11: } 19,
{ 12: } 21,
{ 13: } 23,
{ 14: } 25,
{ 15: } 27,
{ 16: } 29,
{ 17: } 31,
{ 18: } 32,
{ 19: } 34,
{ 20: } 36,
{ 21: } 38,
{ 22: } 40,
{ 23: } 42,
{ 24: } 44,
{ 25: } 46,
{ 26: } 48,
{ 27: } 50,
{ 28: } 52,
{ 29: } 54,
{ 30: } 56,
{ 31: } 58,
{ 32: } 60,
{ 33: } 62,
{ 34: } 64,
{ 35: } 65,
{ 36: } 66,
{ 37: } 67,
{ 38: } 67,
{ 39: } 67,
{ 40: } 67,
{ 41: } 68,
{ 42: } 68,
{ 43: } 68,
{ 44: } 69,
{ 45: } 70,
{ 46: } 71,
{ 47: } 71,
{ 48: } 72,
{ 49: } 73,
{ 50: } 74,
{ 51: } 75,
{ 52: } 76,
{ 53: } 77,
{ 54: } 78,
{ 55: } 79,
{ 56: } 80,
{ 57: } 81,
{ 58: } 81,
{ 59: } 82,
{ 60: } 83,
{ 61: } 84,
{ 62: } 84,
{ 63: } 84,
{ 64: } 84,
{ 65: } 84
);

yykh : array [0..yynstates-1] of Integer = (
{ 0: } 0,
{ 1: } 0,
{ 2: } 2,
{ 3: } 4,
{ 4: } 6,
{ 5: } 8,
{ 6: } 10,
{ 7: } 12,
{ 8: } 14,
{ 9: } 16,
{ 10: } 18,
{ 11: } 20,
{ 12: } 22,
{ 13: } 24,
{ 14: } 26,
{ 15: } 28,
{ 16: } 30,
{ 17: } 31,
{ 18: } 33,
{ 19: } 35,
{ 20: } 37,
{ 21: } 39,
{ 22: } 41,
{ 23: } 43,
{ 24: } 45,
{ 25: } 47,
{ 26: } 49,
{ 27: } 51,
{ 28: } 53,
{ 29: } 55,
{ 30: } 57,
{ 31: } 59,
{ 32: } 61,
{ 33: } 63,
{ 34: } 64,
{ 35: } 65,
{ 36: } 66,
{ 37: } 66,
{ 38: } 66,
{ 39: } 66,
{ 40: } 67,
{ 41: } 67,
{ 42: } 67,
{ 43: } 68,
{ 44: } 69,
{ 45: } 70,
{ 46: } 70,
{ 47: } 71,
{ 48: } 72,
{ 49: } 73,
{ 50: } 74,
{ 51: } 75,
{ 52: } 76,
{ 53: } 77,
{ 54: } 78,
{ 55: } 79,
{ 56: } 80,
{ 57: } 80,
{ 58: } 81,
{ 59: } 82,
{ 60: } 83,
{ 61: } 83,
{ 62: } 83,
{ 63: } 83,
{ 64: } 83,
{ 65: } 84
);

yyml : array [0..yynstates-1] of Integer = (
{ 0: } 1,
{ 1: } 1,
{ 2: } 1,
{ 3: } 3,
{ 4: } 5,
{ 5: } 7,
{ 6: } 9,
{ 7: } 11,
{ 8: } 13,
{ 9: } 15,
{ 10: } 17,
{ 11: } 19,
{ 12: } 21,
{ 13: } 23,
{ 14: } 25,
{ 15: } 27,
{ 16: } 29,
{ 17: } 31,
{ 18: } 32,
{ 19: } 34,
{ 20: } 36,
{ 21: } 38,
{ 22: } 40,
{ 23: } 42,
{ 24: } 44,
{ 25: } 46,
{ 26: } 48,
{ 27: } 50,
{ 28: } 52,
{ 29: } 54,
{ 30: } 56,
{ 31: } 58,
{ 32: } 60,
{ 33: } 62,
{ 34: } 64,
{ 35: } 65,
{ 36: } 66,
{ 37: } 67,
{ 38: } 67,
{ 39: } 67,
{ 40: } 67,
{ 41: } 68,
{ 42: } 68,
{ 43: } 68,
{ 44: } 69,
{ 45: } 70,
{ 46: } 71,
{ 47: } 71,
{ 48: } 72,
{ 49: } 73,
{ 50: } 74,
{ 51: } 75,
{ 52: } 76,
{ 53: } 77,
{ 54: } 78,
{ 55: } 79,
{ 56: } 80,
{ 57: } 81,
{ 58: } 81,
{ 59: } 82,
{ 60: } 83,
{ 61: } 84,
{ 62: } 84,
{ 63: } 84,
{ 64: } 84,
{ 65: } 84
);

yymh : array [0..yynstates-1] of Integer = (
{ 0: } 0,
{ 1: } 0,
{ 2: } 2,
{ 3: } 4,
{ 4: } 6,
{ 5: } 8,
{ 6: } 10,
{ 7: } 12,
{ 8: } 14,
{ 9: } 16,
{ 10: } 18,
{ 11: } 20,
{ 12: } 22,
{ 13: } 24,
{ 14: } 26,
{ 15: } 28,
{ 16: } 30,
{ 17: } 31,
{ 18: } 33,
{ 19: } 35,
{ 20: } 37,
{ 21: } 39,
{ 22: } 41,
{ 23: } 43,
{ 24: } 45,
{ 25: } 47,
{ 26: } 49,
{ 27: } 51,
{ 28: } 53,
{ 29: } 55,
{ 30: } 57,
{ 31: } 59,
{ 32: } 61,
{ 33: } 63,
{ 34: } 64,
{ 35: } 65,
{ 36: } 66,
{ 37: } 66,
{ 38: } 66,
{ 39: } 66,
{ 40: } 67,
{ 41: } 67,
{ 42: } 67,
{ 43: } 68,
{ 44: } 69,
{ 45: } 70,
{ 46: } 70,
{ 47: } 71,
{ 48: } 72,
{ 49: } 73,
{ 50: } 74,
{ 51: } 75,
{ 52: } 76,
{ 53: } 77,
{ 54: } 78,
{ 55: } 79,
{ 56: } 80,
{ 57: } 80,
{ 58: } 81,
{ 59: } 82,
{ 60: } 83,
{ 61: } 83,
{ 62: } 83,
{ 63: } 83,
{ 64: } 83,
{ 65: } 84
);

yytl : array [0..yynstates-1] of Integer = (
{ 0: } 1,
{ 1: } 34,
{ 2: } 67,
{ 3: } 69,
{ 4: } 70,
{ 5: } 72,
{ 6: } 74,
{ 7: } 76,
{ 8: } 78,
{ 9: } 80,
{ 10: } 83,
{ 11: } 85,
{ 12: } 87,
{ 13: } 88,
{ 14: } 89,
{ 15: } 89,
{ 16: } 89,
{ 17: } 89,
{ 18: } 89,
{ 19: } 89,
{ 20: } 89,
{ 21: } 89,
{ 22: } 89,
{ 23: } 89,
{ 24: } 89,
{ 25: } 89,
{ 26: } 89,
{ 27: } 89,
{ 28: } 89,
{ 29: } 89,
{ 30: } 89,
{ 31: } 89,
{ 32: } 89,
{ 33: } 89,
{ 34: } 89,
{ 35: } 89,
{ 36: } 91,
{ 37: } 92,
{ 38: } 94,
{ 39: } 96,
{ 40: } 98,
{ 41: } 99,
{ 42: } 101,
{ 43: } 103,
{ 44: } 104,
{ 45: } 107,
{ 46: } 109,
{ 47: } 111,
{ 48: } 113,
{ 49: } 113,
{ 50: } 113,
{ 51: } 113,
{ 52: } 113,
{ 53: } 113,
{ 54: } 115,
{ 55: } 116,
{ 56: } 116,
{ 57: } 116,
{ 58: } 117,
{ 59: } 118,
{ 60: } 120,
{ 61: } 122,
{ 62: } 124,
{ 63: } 125,
{ 64: } 126,
{ 65: } 127
);

yyth : array [0..yynstates-1] of Integer = (
{ 0: } 33,
{ 1: } 66,
{ 2: } 68,
{ 3: } 69,
{ 4: } 71,
{ 5: } 73,
{ 6: } 75,
{ 7: } 77,
{ 8: } 79,
{ 9: } 82,
{ 10: } 84,
{ 11: } 86,
{ 12: } 87,
{ 13: } 88,
{ 14: } 88,
{ 15: } 88,
{ 16: } 88,
{ 17: } 88,
{ 18: } 88,
{ 19: } 88,
{ 20: } 88,
{ 21: } 88,
{ 22: } 88,
{ 23: } 88,
{ 24: } 88,
{ 25: } 88,
{ 26: } 88,
{ 27: } 88,
{ 28: } 88,
{ 29: } 88,
{ 30: } 88,
{ 31: } 88,
{ 32: } 88,
{ 33: } 88,
{ 34: } 88,
{ 35: } 90,
{ 36: } 91,
{ 37: } 93,
{ 38: } 95,
{ 39: } 97,
{ 40: } 98,
{ 41: } 100,
{ 42: } 102,
{ 43: } 103,
{ 44: } 106,
{ 45: } 108,
{ 46: } 110,
{ 47: } 112,
{ 48: } 112,
{ 49: } 112,
{ 50: } 112,
{ 51: } 112,
{ 52: } 112,
{ 53: } 114,
{ 54: } 115,
{ 55: } 115,
{ 56: } 115,
{ 57: } 116,
{ 58: } 117,
{ 59: } 119,
{ 60: } 121,
{ 61: } 123,
{ 62: } 124,
{ 63: } 125,
{ 64: } 126,
{ 65: } 126
);


var yyn : Integer;

label start, scan, action;

begin

start:

  (* initialize: *)

  yynew;

scan:

  (* mark positions and matches: *)

  for yyn := yykl[yystate] to     yykh[yystate] do yymark(yyk[yyn]);
  for yyn := yymh[yystate] downto yyml[yystate] do yymatch(yym[yyn]);

  if yytl[yystate]>yyth[yystate] then
    goto action; (* dead state *)

  (* get next character: *)

  yyscan;

  (* determine action: *)

  yyn := yytl[yystate];
  while (yyn<=yyth[yystate]) and not (yyactchar in yyt[yyn].cc) do inc(yyn);
  if yyn>yyth[yystate] then
    goto action;
    (* no transition on yyactchar in this state *)

  (* switch to new state: *)

  yystate := yyt[yyn].s;

  goto scan;

action:

  (* execute action: *)

  if yyfind(yyrule) then
    begin
      yyaction(yyrule);
      if yyreject then goto action;
    end
  else if not yydefault and yywrap then
    begin
      yyclear;
      return(0);
    end;

  if not yydone then goto start;

  yylex := yyretval;

end(*yylex*);



    function SQL92GrammarLexer.TokenName(Token: integer): string;
    begin
      result := '<invalid/unknown token>';
      case (Token) of
        identifier_body: result := 'identifier_body';
        national_character_string_literal_start: result := 'national_character_string_literal_start';
        bit_string_literal_start: result := 'bit_string_literal_start';
        string_literal_continuation: result := 'string_literal_continuation';
        hex_string_literal_start: result := 'hex_string_literal_start';
        delimited_identifier: result := 'delimited_identifier';
        unsigned_integer_token: result := 'unsigned_integer_token';
        exact_numeric_token: result := 'exact_numeric_token';
        approximate_numeric_token: result := 'approximate_numeric_token';
        not_equals_operator: result := 'not_equals_operator';
        greater_than_or_equals_operator: result := 'greater_than_or_equals_operator';
        less_than_or_equals_operator: result := 'less_than_or_equals_operator';
        concatenation_operator: result := 'concatenation_operator';
        double_period: result := 'double_period';
        double_quote: result := 'double_quote';
        percent: result := 'percent';
        ampersand: result := 'ampersand';
        quote: result := 'quote';
        left_paren: result := 'left_paren';
        right_paren: result := 'right_paren';
        left_bracket: result := 'left_bracket';
        right_bracket: result := 'right_bracket';
        asterisk: result := 'asterisk';
        plus_sign: result := 'plus_sign';
        comma: result := 'comma';
        minus_sign: result := 'minus_sign';
        period: result := 'period';
        solidus: result := 'solidus';
        colon: result := 'colon';
        semicolon: result := 'semicolon';
        less_than_operator: result := 'less_than_operator';
        equals_operator: result := 'equals_operator';
        greater_than_operator: result := 'greater_than_operator';
        question_mark: result := 'question_mark';
        underscore: result := 'underscore';
        vertical_bar: result := 'vertical_bar';

	_ABSOLUTE: result := '_ABSOLUTE';
	_ACTION: result := '_ACTION';
	_ADD: result := '_ADD';
	_ALL: result := '_ALL';
	_ALLOCATE: result := '_ALLOCATE';
	_ALTER: result := '_ALTER';
	_AND: result := '_AND';
	_ANY: result := '_ANY';
	_ARE: result := '_ARE';
	_AS: result := '_AS';
	_ASC: result := '_ASC';
	_ASSERTION: result := '_ASSERTION';
	_AT: result := '_AT';
	_AUTHORIZATION: result := '_AUTHORIZATION';
	_AVG: result := '_AVG';
	_BEGIN: result := '_BEGIN';
	_BETWEEN: result := '_BETWEEN';
        _BIGINT: result := '_BIGINT';
	_BIT: result := '_BIT';
	_BIT_LENGTH: result := '_BIT_LENGTH';
	_BOTH: result := '_BOTH';
	_BY: result := '_BY';
	_CASCADE: result := '_CASCADE';
	_CASCADED: result := '_CASCADED';
	_CASE: result := '_CASE';
	_CAST: result := '_CAST';
	_CATALOG: result := '_CATALOG';
	_CHAR: result := '_CHAR';
	_CHARACTER: result := '_CHARACTER';
	_CHARACTER_LENGTH: result := '_CHARACTER_LENGTH';
	_CHAR_LENGTH: result := '_CHAR_LENGTH';
	_CHECK: result := '_CHECK';
	_CLOSE: result := '_CLOSE';
	_COALESCE: result := '_COALESCE';
	_COLLATE: result := '_COLLATE';
	_COLLATION: result := '_COLLATION';
	_COLUMN: result := '_COLUMN';
	_COMMIT: result := '_COMMIT';
	_CONNECT: result := '_CONNECT';
	_CONNECTION: result := '_CONNECTION';
	_CONSTRAINT: result := '_CONSTRAINT';
	_CONSTRAINTS: result := '_CONSTRAINTS';
	_CONTINUE: result := '_CONTINUE';
	_CONVERT: result := '_CONVERT';
	_CORRESPONDING: result := '_CORRESPONDING';
	_COUNT: result := '_COUNT';
	_CREATE: result := '_CREATE';
	_CROSS: result := '_CROSS';
	_CURRENT: result := '_CURRENT';
	_CURRENT_DATE: result := '_CURRENT_DATE';
	_CURRENT_TIME: result := '_CURRENT_TIME';
	_CURRENT_TIMESTAMP: result := '_CURRENT_TIMESTAMP';
	_CURRENT_USER: result := '_CURRENT_USER';
	_CURSOR: result := '_CURSOR';
	_DATE: result := '_DATE';
	_DAY: result := '_DAY';
	_DEALLOCATE: result := '_DEALLOCATE';
	_DEC: result := '_DEC';
	_DECIMAL: result := '_DECIMAL';
	_DECLARE: result := '_DECLARE';
	_DEFAULT: result := '_DEFAULT';
	_DEFERRABLE: result := '_DEFERRABLE';
	_DEFERRED: result := '_DEFERRED';
	_DELETE: result := '_DELETE';
	_DESC: result := '_DESC';
	_DESCRIBE: result := '_DESCRIBE';
	_DESCRIPTOR: result := '_DESCRIPTOR';
	_DIAGNOSTICS: result := '_DIAGNOSTICS';
	_DISCONNECT: result := '_DISCONNECT';
	_DISTINCT: result := '_DISTINCT';
	_DOMAIN: result := '_DOMAIN';
	_DOUBLE: result := '_DOUBLE';
	_DROP: result := '_DROP';
	_ELSE: result := '_ELSE';
	_END: result := '_END';
	_END_EXEC: result := '_END-EXEC';
	_ESCAPE: result := '_ESCAPE';
	_EXCEPT: result := '_EXCEPT';
	_EXCEPTION: result := '_EXCEPTION';
	_EXEC: result := '_EXEC';
	_EXECUTE: result := '_EXECUTE';
	_EXISTS: result := '_EXISTS';
	_EXTERNAL: result := '_EXTERNAL';
	_EXTRACT: result := '_EXTRACT';
	_FALSE: result := '_FALSE';
	_FETCH: result := '_FETCH';
	_FIRST: result := '_FIRST';
	_FLOAT: result := '_FLOAT';
	_FOR: result := '_FOR';
	_FOREIGN: result := '_FOREIGN';
	_FOUND: result := '_FOUND';
	_FROM: result := '_FROM';
	_FULL: result := '_FULL';
	_GET: result := '_GET';
	_GLOBAL: result := '_GLOBAL';
	_GO: result := '_GO';
	_GOTO: result := '_GOTO';
	_GRANT: result := '_GRANT';
	_GROUP: result := '_GROUP';
	_HAVING: result := '_HAVING';
	_HOUR: result := '_HOUR';
	_IDENTITY: result := '_IDENTITY';
	_IMMEDIATE: result := '_IMMEDIATE';
	_IN: result := '_IN';
	_INDICATOR: result := '_INDICATOR';
	_INITIALLY: result := '_INITIALLY';
	_INNER: result := '_INNER';
	_INPUT: result := '_INPUT';
	_INSENSITIVE: result := '_INSENSITIVE';
	_INSERT: result := '_INSERT';
	_INT: result := '_INT';
	_INTEGER: result := '_INTEGER';
	_INTERSECT: result := '_INTERSECT';
	_INTERVAL: result := '_INTERVAL';
	_INTO: result := '_INTO';
	_IS: result := '_IS';
	_ISOLATION: result := '_ISOLATION';
	_JOIN: result := '_JOIN';
	_KEY: result := '_KEY';
	_LANGUAGE: result := '_LANGUAGE';
	_LAST: result := '_LAST';
	_LEADING: result := '_LEADING';
	_LEFT: result := '_LEFT';
	_LEVEL: result := '_LEVEL';
	_LIKE: result := '_LIKE';
	_LOCAL: result := '_LOCAL';
	_LOWER: result := '_LOWER';
	_MATCH: result := '_MATCH';
	_MAX: result := '_MAX';
	_MIN: result := '_MIN';
	_MINUTE: result := '_MINUTE';
	_MODULE: result := '_MODULE';
	_MONTH: result := '_MONTH';
	_NAMES: result := '_NAMES';
	_NATIONAL: result := '_NATIONAL';
	_NATURAL: result := '_NATURAL';
	_NCHAR: result := '_NCHAR';
	_NEXT: result := '_NEXT';
	_NO: result := '_NO';
	_NOT: result := '_NOT';
	_NULL: result := '_NULL';
	_NULLIF: result := '_NULLIF';
	_NUMERIC: result := '_NUMERIC';
	_OCTET_LENGTH: result := '_OCTET_LENGTH';
	_OF: result := '_OF';
	_ON: result := '_ON';
	_ONLY: result := '_ONLY';
	_OPEN: result := '_OPEN';
	_OPTION: result := '_OPTION';
	_OR: result := '_OR';
	_ORDER: result := '_ORDER';
	_OUTER: result := '_OUTER';
	_OUTPUT: result := '_OUTPUT';
	_OVERLAPS: result := '_OVERLAPS';
	_PAD: result := '_PAD';
	_PARTIAL: result := '_PARTIAL';
	_POSITION: result := '_POSITION';
	_PRECISION: result := '_PRECISION';
	_PREPARE: result := '_PREPARE';
	_PRESERVE: result := '_PRESERVE';
	_PRIMARY: result := '_PRIMARY';
	_PRIOR: result := '_PRIOR';
	_PRIVILEGES: result := '_PRIVILEGES';
	_PROCEDURE: result := '_PROCEDURE';
	_PUBLIC: result := '_PUBLIC';
	_READ: result := '_READ';
	_REAL: result := '_REAL';
	_REFERENCES: result := '_REFERENCES';
	_RELATIVE: result := '_RELATIVE';
	_RESTRICT: result := '_RESTRICT';
	_REVOKE: result := '_REVOKE';
	_RIGHT: result := '_RIGHT';
	_ROLLBACK: result := '_ROLLBACK';
	_ROWS: result := '_ROWS';
	_SCHEMA: result := '_SCHEMA';
	_SCROLL: result := '_SCROLL';
	_SECOND: result := '_SECOND';
	_SECTION: result := '_SECTION';
	_SELECT: result := '_SELECT';
	_SESSION: result := '_SESSION';
	_SESSION_USER: result := '_SESSION_USER';
	_SET: result := '_SET';
	_SIZE: result := '_SIZE';
	_SMALLINT: result := '_SMALLINT';
	_SOME: result := '_SOME';
	_SPACE: result := '_SPACE';
	_SQL: result := '_SQL';
	_SQLCODE: result := '_SQLCODE';
	_SQLERROR: result := '_SQLERROR';
	_SQLSTATE: result := '_SQLSTATE';
	_SUBSTRING: result := '_SUBSTRING';
	_SUM: result := '_SUM';
	_SYSTEM_USER: result := '_SYSTEM_USER';
	_TABLE: result := '_TABLE';
	_TEMPORARY: result := '_TEMPORARY';
	_THEN: result := '_THEN';
	_TIME: result := '_TIME';
	_TIMESTAMP: result := '_TIMESTAMP';
	_TIMEZONE_HOUR: result := '_TIMEZONE_HOUR';
	_TIMEZONE_MINUTE: result := '_TIMEZONE_MINUTE';
	_TO: result := '_TO';
	_TRAILING: result := '_TRAILING';
	_TRANSACTION: result := '_TRANSACTION';
	_TRANSLATE: result := '_TRANSLATE';
	_TRANSLATION: result := '_TRANSLATION';
	_TRIM: result := '_TRIM';
	_TRUE: result := '_TRUE';
	_UNION: result := '_UNION';
	_UNION_JOIN: result := '_UNION_JOIN';
	_UNIQUE: result := '_UNIQUE';
	_UNKNOWN: result := '_UNKNOWN';
	_UPDATE: result := '_UPDATE';
	_UPPER: result := '_UPPER';
	_USAGE: result := '_USAGE';
	_USER: result := '_USER';
	_USING: result := '_USING';
	_VALUE: result := '_VALUE';
	_VALUES: result := '_VALUES';
	_VARCHAR: result := '_VARCHAR';
	_VARYING: result := '_VARYING';
	_VIEW: result := '_VIEW';
	_WHEN: result := '_WHEN';
	_WHENEVER: result := '_WHENEVER';
	_WHERE: result := '_WHERE';
	_WITH: result := '_WITH';
	_WORK: result := '_WORK';
	_WRITE: result := '_WRITE';
	_YEAR: result := '_YEAR';
	_ZONE: result := '_ZONE';

        _ADA: result := '_ADA';
        _C: result := '_C';
        _COBOL: result := '_COBOL';
        _EXCLUSIVE: result := '_EXCLUSIVE';
        _COMMITTED: result := '_COMMITTED';
        _FORTRAN: result := '_FORTRAN';
        _MUMPS: result := '_MUMPS';
        _PASCAL: result := '_PASCAL';
        _PLI: result := '_PLI';
        _REPEATABLE: result := '_REPEATABLE';
        _SERIALIZABLE: result := '_SERIALIZABLE';
        _SNAPSHOT: result := '_SNAPSHOT';
        _START: result := '_START';
        _UNCOMMITTED: result := '_UNCOMMITTED';

        LEX_ERROR: result := 'LEX_ERROR';

      else
      end;
    end;

  function SQL92GrammarLexer.BestIdentifierOrLiteral: integer;
  var
    TokenUpper: String;
  begin
    TokenUpper := string(yytext);
    Assert(Length(TokenUpper)>0);
    TokenUpper := UpperCase(TokenUpper);
    result := Ord(identifier_body);
    case TokenUpper[1] of
      'A' :
        if TokenUpper = ('ABSOLUTE') then result := Ord(_ABSOLUTE)
        else if TokenUpper = ('ACTION') then result := Ord(_ACTION)
        else if TokenUpper = ('ADA') then result := Ord(_ADA)
        else if TokenUpper = ('ADD') then result := Ord(_ADD)
        else if TokenUpper = ('ALL') then result := Ord(_ALL)
        else if TokenUpper = ('ALLOCATE') then result := Ord(_ALLOCATE)
        else if TokenUpper = ('ALTER') then result := Ord(_ALTER)
        else if TokenUpper = ('AND') then result := Ord(_AND)
        else if TokenUpper = ('ANY') then result := Ord(_ANY)
        else if TokenUpper = ('ARE') then result := Ord(_ARE)
        else if TokenUpper = ('AS') then result := Ord(_AS)
        else if TokenUpper = ('ASC') then result := Ord(_ASC)
        else if TokenUpper = ('ASSERTION') then result := Ord(_ASSERTION)
        else if TokenUpper = ('AT') then result := Ord(_AT)
        else if TokenUpper = ('AUTHORIZATION') then result := Ord(_AUTHORIZATION)
        else if TokenUpper = ('AVG') then result := Ord(_AVG);
      'B':
        if TokenUpper = ('BEGIN') then result := Ord(_BEGIN)
        else if TokenUpper = ('BETWEEN') then result := Ord(_BETWEEN)
        else if TokenUpper = ('BIGINT') then result := Ord(_BIGINT)
        else if TokenUpper = ('BIT') then result := Ord(_BIT)
        else if TokenUpper = ('BIT_LENGTH') then result := Ord(_BIT_LENGTH)
        else if TokenUpper = ('BOTH') then result := Ord(_BOTH)
        else if TokenUpper = ('BY') then result := Ord(_BY);
      'C':
        if TokenUpper = ('C') then result := Ord(_C)
        else if TokenUpper = ('CASCADE') then result := Ord(_CASCADE)
        else if TokenUpper = ('CASCADED') then result := Ord(_CASCADED)
        else if TokenUpper = ('CASE') then result := Ord(_CASE)
        else if TokenUpper = ('CAST') then result := Ord(_CAST)
        else if TokenUpper = ('CATALOG') then result := Ord(_CATALOG)
        else if TokenUpper = ('CHAR') then result := Ord(_CHAR)
        else if TokenUpper = ('CHARACTER') then result := Ord(_CHARACTER)
        else if TokenUpper = ('CHARACTER_LENGTH') then result := Ord(_CHARACTER_LENGTH)
        else if TokenUpper = ('CHAR_LENGTH') then result := Ord(_CHAR_LENGTH)
        else if TokenUpper = ('CHECK') then result := Ord(_CHECK)
        else if TokenUpper = ('CLOSE') then result := Ord(_CLOSE)
        else if TokenUpper = ('COALESCE') then result := Ord(_COALESCE)
        else if TokenUpper = ('COBOL') then result := Ord(_COBOL)
        else if TokenUpper = ('COLLATE') then result := Ord(_COLLATE)
        else if TokenUpper = ('COLLATION') then result := Ord(_COLLATION)
        else if TokenUpper = ('COLUMN') then result := Ord(_COLUMN)
        else if TokenUpper = ('COMMIT') then result := Ord(_COMMIT)
        else if TokenUpper = ('COMMITTED') then result := Ord(_COMMITTED)
        else if TokenUpper = ('CONNECT') then result := Ord(_CONNECT)
        else if TokenUpper = ('CONNECTION') then result := Ord(_CONNECTION)
        else if TokenUpper = ('CONSTRAINT') then result := Ord(_CONSTRAINT)
        else if TokenUpper = ('CONSTRAINTS') then result := Ord(_CONSTRAINTS)
        else if TokenUpper = ('CONTINUE') then result := Ord(_CONTINUE)
        else if TokenUpper = ('CONVERT') then result := Ord(_CONVERT)
        else if TokenUpper = ('CORRESPONDING') then result := Ord(_CORRESPONDING)
        else if TokenUpper = ('COUNT') then result := Ord(_COUNT)
        else if TokenUpper = ('CREATE') then result := Ord(_CREATE)
        else if TokenUpper = ('CROSS') then result := Ord(_CROSS)
        else if TokenUpper = ('CURRENT') then result := Ord(_CURRENT)
        else if TokenUpper = ('CURRENT_DATE') then result := Ord(_CURRENT_DATE)
        else if TokenUpper = ('CURRENT_TIME') then result := Ord(_CURRENT_TIME)
        else if TokenUpper = ('CURRENT_TIMESTAMP') then result := Ord(_CURRENT_TIMESTAMP)
        else if TokenUpper = ('CURRENT_USER') then result := Ord(_CURRENT_USER)
        else if TokenUpper = ('CURSOR') then result := Ord(_CURSOR);
      'D':
        if TokenUpper = ('DATE') then result := Ord(_DATE)
        else if TokenUpper = ('DAY') then result := Ord(_DAY)
        else if TokenUpper = ('DEALLOCATE') then result := Ord(_DEALLOCATE)
        else if TokenUpper = ('DEC') then result := Ord(_DEC)
        else if TokenUpper = ('DECIMAL') then result := Ord(_DECIMAL)
        else if TokenUpper = ('DECLARE') then result := Ord(_DECLARE)
        else if TokenUpper = ('DEFAULT') then result := Ord(_DEFAULT)
        else if TokenUpper = ('DEFERRABLE') then result := Ord(_DEFERRABLE)
        else if TokenUpper = ('DEFERRED') then result := Ord(_DEFERRED)
        else if TokenUpper = ('DELETE') then result := Ord(_DELETE)
        else if TokenUpper = ('DESC') then result := Ord(_DESC)
        else if TokenUpper = ('DESCRIBE') then result := Ord(_DESCRIBE)
        else if TokenUpper = ('DESCRIPTOR') then result := Ord(_DESCRIPTOR)
        else if TokenUpper = ('DIAGNOSTICS') then result := Ord(_DIAGNOSTICS)
        else if TokenUpper = ('DISCONNECT') then result := Ord(_DISCONNECT)
        else if TokenUpper = ('DISTINCT') then result := Ord(_DISTINCT)
        else if TokenUpper = ('DOMAIN') then result := Ord(_DOMAIN)
        else if TokenUpper = ('DOUBLE') then result := Ord(_DOUBLE)
        else if TokenUpper = ('DROP') then result := Ord(_DROP);
      'E':
        if TokenUpper = ('ELSE') then result := Ord(_ELSE)
        else if TokenUpper = ('END') then result := Ord(_END)
        else if TokenUpper = ('END_EXEC') then result := Ord(_END_EXEC)
        else if TokenUpper = ('ESCAPE') then result := Ord(_ESCAPE)
        else if TokenUpper = ('EXCEPT') then result := Ord(_EXCEPT)
        else if TokenUpper = ('EXCEPTION') then result := Ord(_EXCEPTION)
        else if TokenUpper = ('EXCLUSIVE') then result := Ord(_EXCLUSIVE)
        else if TokenUpper = ('EXEC') then result := Ord(_EXEC)
        else if TokenUpper = ('EXECUTE') then result := Ord(_EXECUTE)
        else if TokenUpper = ('EXISTS') then result := Ord(_EXISTS)
        else if TokenUpper = ('EXTERNAL') then result := Ord(_EXTERNAL)
        else if TokenUpper = ('EXTRACT') then result := Ord(_EXTRACT);
      'F':
        if TokenUpper = ('FALSE') then result := Ord(_FALSE)
        else if TokenUpper = ('FETCH') then result := Ord(_FETCH)
        else if TokenUpper = ('FIRST') then result := Ord(_FIRST)
        else if TokenUpper = ('FLOAT') then result := Ord(_FLOAT)
        else if TokenUpper = ('FOR') then result := Ord(_FOR)
        else if TokenUpper = ('FORTRAN') then result := Ord(_FORTRAN)
        else if TokenUpper = ('FOREIGN') then result := Ord(_FOREIGN)
        else if TokenUpper = ('FOUND') then result := Ord(_FOUND)
        else if TokenUpper = ('FROM') then result := Ord(_FROM)
        else if TokenUpper = ('FULL') then result := Ord(_FULL);
      'G':
        if TokenUpper = ('GET') then result := Ord(_GET)
        else if TokenUpper = ('GLOBAL') then result := Ord(_GLOBAL)
        else if TokenUpper = ('GO') then result := Ord(_GO)
        else if TokenUpper = ('GOTO') then result := Ord(_GOTO)
        else if TokenUpper = ('GRANT') then result := Ord(_GRANT)
        else if TokenUpper = ('GROUP') then result := Ord(_GROUP);
      'H':
        if TokenUpper = ('HAVING') then result := Ord(_HAVING)
        else if TokenUpper = ('HOUR') then result := Ord(_HOUR);
      'I':
        if TokenUpper = ('IDENTITY') then result := Ord(_IDENTITY)
        else if TokenUpper = ('IMMEDIATE') then result := Ord(_IMMEDIATE)
        else if TokenUpper = ('IN') then result := Ord(_IN)
        else if TokenUpper = ('INDICATOR') then result := Ord(_INDICATOR)
        else if TokenUpper = ('INITIALLY') then result := Ord(_INITIALLY)
        else if TokenUpper = ('INNER') then result := Ord(_INNER)
        else if TokenUpper = ('INPUT') then result := Ord(_INPUT)
        else if TokenUpper = ('INSENSITIVE') then result := Ord(_INSENSITIVE)
        else if TokenUpper = ('INSERT') then result := Ord(_INSERT)
        else if TokenUpper = ('INT') then result := Ord(_INT)
        else if TokenUpper = ('INTEGER') then result := Ord(_INTEGER)
        else if TokenUpper = ('INTERSECT') then result := Ord(_INTERSECT)
        else if TokenUpper = ('INTERVAL') then result := Ord(_INTERVAL)
        else if TokenUpper = ('INTO') then result := Ord(_INTO)
        else if TokenUpper = ('IS') then result := Ord(_IS)
        else if TokenUpper = ('ISOLATION') then result := Ord(_ISOLATION);
      'J':
        if TokenUpper = ('JOIN') then result := Ord(_JOIN);
      'K':
        if TokenUpper = ('KEY') then result := Ord(_KEY);
      'L':
        if TokenUpper = ('LANGUAGE') then result := Ord(_LANGUAGE)
        else if TokenUpper = ('LAST') then result := Ord(_LAST)
        else if TokenUpper = ('LEADING') then result := Ord(_LEADING)
        else if TokenUpper = ('LEFT') then result := Ord(_LEFT)
        else if TokenUpper = ('LEVEL') then result := Ord(_LEVEL)
        else if TokenUpper = ('LIKE') then result := Ord(_LIKE)
        else if TokenUpper = ('LOCAL') then result := Ord(_LOCAL)
        else if TokenUpper = ('LOWER') then result := Ord(_LOWER);
      'M':
        if TokenUpper = ('MATCH') then result := Ord(_MATCH)
        else if TokenUpper = ('MAX') then result := Ord(_MAX)
        else if TokenUpper = ('MIN') then result := Ord(_MIN)
        else if TokenUpper = ('MINUTE') then result := Ord(_MINUTE)
        else if TokenUpper = ('MODULE') then result := Ord(_MODULE)
        else if TokenUpper = ('MONTH') then result := Ord(_MONTH)
        else if TokenUpper = ('MUMPS') then result := Ord(_MUMPS);
      'N':
        if TokenUpper = ('NAMES') then result := Ord(_NAMES)
        else if TokenUpper = ('NATIONAL') then result := Ord(_NATIONAL)
        else if TokenUpper = ('NATURAL') then result := Ord(_NATURAL)
        else if TokenUpper = ('NCHAR') then result := Ord(_NCHAR)
        else if TokenUpper = ('NEXT') then result := Ord(_NEXT)
        else if TokenUpper = ('NO') then result := Ord(_NO)
        else if TokenUpper = ('NOT') then result := Ord(_NOT)
        else if TokenUpper = ('NULL') then result := Ord(_NULL)
        else if TokenUpper = ('NULLIF') then result := Ord(_NULLIF)
        else if TokenUpper = ('NUMERIC') then result := Ord(_NUMERIC);
      'O':
        if TokenUpper = ('OCTET_LENGTH') then result := Ord(_OCTET_LENGTH)
        else if TokenUpper = ('OF') then result := Ord(_OF)
        else if TokenUpper = ('ON') then result := Ord(_ON)
        else if TokenUpper = ('ONLY') then result := Ord(_ONLY)
        else if TokenUpper = ('OPEN') then result := Ord(_OPEN)
        else if TokenUpper = ('OPTION') then result := Ord(_OPTION)
        else if TokenUpper = ('OR') then result := Ord(_OR)
        else if TokenUpper = ('ORDER') then result := Ord(_ORDER)
        else if TokenUpper = ('OUTER') then result := Ord(_OUTER)
        else if TokenUpper = ('OUTPUT') then result := Ord(_OUTPUT)
        else if TokenUpper = ('OVERLAPS') then result := Ord(_OVERLAPS);
      'P':
        if TokenUpper = ('PAD') then result := Ord(_PAD)
        else if TokenUpper = ('PARTIAL') then result := Ord(_PARTIAL)
        else if TokenUpper = ('PASCAL') then result := Ord(_PASCAL)
        else if TokenUpper = ('PLI') then result := Ord(_PLI)
        else if TokenUpper = ('POSITION') then result := Ord(_POSITION)
        else if TokenUpper = ('PRECISION') then result := Ord(_PRECISION)
        else if TokenUpper = ('PREPARE') then result := Ord(_PREPARE)
        else if TokenUpper = ('PRESERVE') then result := Ord(_PRESERVE)
        else if TokenUpper = ('PRIMARY') then result := Ord(_PRIMARY)
        else if TokenUpper = ('PRIOR') then result := Ord(_PRIOR)
        else if TokenUpper = ('PRIVILEGES') then result := Ord(_PRIVILEGES)
        else if TokenUpper = ('PROCEDURE') then result := Ord(_PROCEDURE)
        else if TokenUpper = ('PUBLIC') then result := Ord(_PUBLIC);
      'R':
        if TokenUpper = ('READ') then result := Ord(_READ)
        else if TokenUpper = ('REAL') then result := Ord(_REAL)
        else if TokenUpper = ('REFERENCES') then result := Ord(_REFERENCES)
        else if TokenUpper = ('RELATIVE') then result := Ord(_RELATIVE)
        else if TokenUpper = ('REPEATABLE') then result := Ord(_REPEATABLE)
        else if TokenUpper = ('RESTRICT') then result := Ord(_RESTRICT)
        else if TokenUpper = ('REVOKE') then result := Ord(_REVOKE)
        else if TokenUpper = ('RIGHT') then result := Ord(_RIGHT)
        else if TokenUpper = ('ROLLBACK') then result := Ord(_ROLLBACK)
        else if TokenUpper = ('ROWS') then result := Ord(_ROWS);
      'S':
        if TokenUpper = ('SCHEMA') then result := Ord(_SCHEMA)
        else if TokenUpper = ('SCROLL') then result := Ord(_SCROLL)
        else if TokenUpper = ('SECOND') then result := Ord(_SECOND)
        else if TokenUpper = ('SECTION') then result := Ord(_SECTION)
        else if TokenUpper = ('SELECT') then result := Ord(_SELECT)
        else if TokenUpper = ('SERIALIZABLE') then result := Ord(_SERIALIZABLE)
        else if TokenUpper = ('SESSION') then result := Ord(_SESSION)
        else if TokenUpper = ('SESSION_USER') then result := Ord(_SESSION_USER)
        else if TokenUpper = ('SET') then result := Ord(_SET)
        else if TokenUpper = ('SIZE') then result := Ord(_SIZE)
        else if TokenUpper = ('SMALLINT') then result := Ord(_SMALLINT)
        else if TokenUpper = ('SNAPSHOT') then result := Ord(_SNAPSHOT)
        else if TokenUpper = ('SOME') then result := Ord(_SOME)
        else if TokenUpper = ('SPACE') then result := Ord(_SPACE)
        else if TokenUpper = ('SQL') then result := Ord(_SQL)
        else if TokenUpper = ('SQLCODE') then result := Ord(_SQLCODE)
        else if TokenUpper = ('SQLERROR') then result := Ord(_SQLERROR)
        else if TokenUpper = ('SQLSTATE') then result := Ord(_SQLSTATE)
        else if TokenUpper = ('START') then result := Ord(_START)
        else if TokenUpper = ('SUBSTRING') then result := Ord(_SUBSTRING)
        else if TokenUpper = ('SUM') then result := Ord(_SUM)
        else if TokenUpper = ('SYSTEM_USER') then result := Ord(_SYSTEM_USER);
      'T':
        if TokenUpper = ('TABLE') then result := Ord(_TABLE)
        else if TokenUpper = ('TEMPORARY') then result := Ord(_TEMPORARY)
        else if TokenUpper = ('THEN') then result := Ord(_THEN)
        else if TokenUpper = ('TIME') then result := Ord(_TIME)
        else if TokenUpper = ('TIMESTAMP') then result := Ord(_TIMESTAMP)
        else if TokenUpper = ('TIMEZONE_HOUR') then result := Ord(_TIMEZONE_HOUR)
        else if TokenUpper = ('TIMEZONE_MINUTE') then result := Ord(_TIMEZONE_MINUTE)
        else if TokenUpper = ('TO') then result := Ord(_TO)
        else if TokenUpper = ('TRAILING') then result := Ord(_TRAILING)
        else if TokenUpper = ('TRANSACTION') then result := Ord(_TRANSACTION)
        else if TokenUpper = ('TRANSLATE') then result := Ord(_TRANSLATE)
        else if TokenUpper = ('TRANSLATION') then result := Ord(_TRANSLATION)
        else if TokenUpper = ('TRIM') then result := Ord(_TRIM)
        else if TokenUpper = ('TRUE') then result := Ord(_TRUE);
      'U':
        if TokenUpper = ('UNION') then result := Ord(_UNION)
        else if TokenUpper = ('UNIQUE') then result := Ord(_UNIQUE)
        else if TokenUpper = ('UNCOMMITTED') then result := Ord(_UNCOMMITTED)
        else if TokenUpper = ('UNKNOWN') then result := Ord(_UNKNOWN)
        else if TokenUpper = ('UPDATE') then result := Ord(_UPDATE)
        else if TokenUpper = ('UPPER') then result := Ord(_UPPER)
        else if TokenUpper = ('USAGE') then result := Ord(_USAGE)
        else if TokenUpper = ('USER') then result := Ord(_USER)
        else if TokenUpper = ('USING') then result := Ord(_USING);
      'V':
        if TokenUpper = ('VALUE') then result := Ord(_VALUE)
        else if TokenUpper = ('VALUES') then result := Ord(_VALUES)
        else if TokenUpper = ('VARCHAR') then result := Ord(_VARCHAR)
        else if TokenUpper = ('VARYING') then result := Ord(_VARYING)
        else if TokenUpper = ('VIEW') then result := Ord(_VIEW);
      'W':
        if TokenUpper = ('WHEN') then result := Ord(_WHEN)
        else if TokenUpper = ('WHENEVER') then result := Ord(_WHENEVER)
        else if TokenUpper = ('WHERE') then result := Ord(_WHERE)
        else if TokenUpper = ('WITH') then result := Ord(_WITH)
        else if TokenUpper = ('WORK') then result := Ord(_WORK)
        else if TokenUpper = ('WRITE') then result := Ord(_WRITE);
      'Y':
        if TokenUpper = ('YEAR') then result := Ord(_YEAR);
      'Z':
        if TokenUpper = ('ZONE') then result := Ord(_ZONE);
      else
    end;
  end;

end.


