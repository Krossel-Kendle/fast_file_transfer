unit FFT.Common;

interface

uses
  System.SysUtils, System.JSON;

type
  TProgressMode = (pmFiles, pmBytes);
  TParallelRunMode = (prNone, prMinimal, prSoft, prMedium, prMoreParallel, prHyperParallel);

  TFileTransferItem = record
    FullPath: string;
    RelativePath: string;
    Size: Int64;
  end;

  TChunkTransferItem = record
    Index: Integer;
    Offset: Int64;
    Size: Int64;
  end;

function JsonGetString(const Obj: TJSONObject; const Name: string;
  const DefaultValue: string = ''): string;
function JsonGetInt64(const Obj: TJSONObject; const Name: string;
  const DefaultValue: Int64 = 0): Int64;
function JsonGetInt(const Obj: TJSONObject; const Name: string;
  const DefaultValue: Integer = 0): Integer;
function JsonGetBool(const Obj: TJSONObject; const Name: string;
  const DefaultValue: Boolean = False): Boolean;
function CalcPercentInt64(const Value, Total: Int64): Integer;
function CalcPercentInt(const Value, Total: Integer): Integer;

implementation

function JsonGetString(const Obj: TJSONObject; const Name: string;
  const DefaultValue: string = ''): string;
var
  Value: TJSONValue;
begin
  Result := DefaultValue;
  if not Assigned(Obj) then
    Exit;
  Value := Obj.Values[Name];
  if Assigned(Value) then
    Result := Value.Value;
end;

function JsonGetInt64(const Obj: TJSONObject; const Name: string;
  const DefaultValue: Int64 = 0): Int64;
begin
  Result := StrToInt64Def(JsonGetString(Obj, Name, IntToStr(DefaultValue)), DefaultValue);
end;

function JsonGetInt(const Obj: TJSONObject; const Name: string;
  const DefaultValue: Integer = 0): Integer;
begin
  Result := StrToIntDef(JsonGetString(Obj, Name, IntToStr(DefaultValue)), DefaultValue);
end;

function JsonGetBool(const Obj: TJSONObject; const Name: string;
  const DefaultValue: Boolean = False): Boolean;
begin
  Result := SameText(JsonGetString(Obj, Name, BoolToStr(DefaultValue, True)), 'true');
end;

function CalcPercentInt64(const Value, Total: Int64): Integer;
begin
  if Total <= 0 then
    Exit(0);
  Result := Round((Value * 100.0) / Total);
  if Result < 0 then
    Result := 0;
  if Result > 100 then
    Result := 100;
end;

function CalcPercentInt(const Value, Total: Integer): Integer;
begin
  if Total <= 0 then
    Exit(0);
  Result := Round((Value * 100.0) / Total);
  if Result < 0 then
    Result := 0;
  if Result > 100 then
    Result := 100;
end;

end.
