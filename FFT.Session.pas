unit FFT.Session;

interface

uses
  System.SysUtils, System.IOUtils, System.Generics.Collections, System.SyncObjs,
  FFT.Common;

type
  TChunkFileState = class
  private
    FLock: TCriticalSection;
    FReceivedChunks: TDictionary<Integer, Int64>;
  public
    RelativePath: string;
    TargetPath: string;
    PartsPath: string;
    ExpectedHash: string;
    ExpectedSize: Int64;
    ChunkCount: Integer;
    ChunkSize: Int64;
    constructor Create;
    destructor Destroy; override;
    procedure MarkChunk(const ChunkIndex: Integer; const AChunkSize: Int64);
    function HasChunk(const ChunkIndex: Integer): Boolean;
    function IsComplete: Boolean;
    function FirstMissingChunk: Integer;
  end;

  TReceiveSession = class
  private
    FLock: TCriticalSection;
    FCompletedFiles: TDictionary<string, Int64>;
    FChunkFiles: TObjectDictionary<string, TChunkFileState>;
  public
    SessionId: string;
    RootFolderName: string;
    BasePath: string;
    ExpectedFiles: Integer;
    TotalBytes: Int64;
    ProgressMode: TProgressMode;
    ReceivedFiles: Integer;
    ReceivedBytes: Int64;
    constructor Create;
    destructor Destroy; override;
    procedure AddCompletedFile(const RelativePath: string; const FileSize: Int64);
    procedure Snapshot(out AReceivedFiles: Integer; out AExpectedFiles: Integer;
      out AReceivedBytes: Int64; out ATotalBytes: Int64; out AMode: TProgressMode);
    function BeginChunkFile(const RelativePath, TargetPath: string; const ExpectedSize: Int64;
      const ExpectedHash: string; const ChunkCount: Integer; const ChunkSize: Int64): TChunkFileState;
    function GetChunkFile(const RelativePath: string): TChunkFileState;
    procedure RemoveChunkFile(const RelativePath: string);
  end;

implementation

constructor TChunkFileState.Create;
begin
  inherited;
  FLock := TCriticalSection.Create;
  FReceivedChunks := TDictionary<Integer, Int64>.Create;
end;

destructor TChunkFileState.Destroy;
begin
  FReceivedChunks.Free;
  FLock.Free;
  inherited;
end;

procedure TChunkFileState.MarkChunk(const ChunkIndex: Integer; const AChunkSize: Int64);
begin
  FLock.Acquire;
  try
    if FReceivedChunks.ContainsKey(ChunkIndex) then
      FReceivedChunks[ChunkIndex] := AChunkSize
    else
      FReceivedChunks.Add(ChunkIndex, AChunkSize);
  finally
    FLock.Release;
  end;
end;

function TChunkFileState.HasChunk(const ChunkIndex: Integer): Boolean;
begin
  FLock.Acquire;
  try
    Result := FReceivedChunks.ContainsKey(ChunkIndex);
  finally
    FLock.Release;
  end;
end;

function TChunkFileState.IsComplete: Boolean;
begin
  FLock.Acquire;
  try
    Result := (ChunkCount > 0) and (FReceivedChunks.Count >= ChunkCount);
  finally
    FLock.Release;
  end;
end;

function TChunkFileState.FirstMissingChunk: Integer;
var
  I: Integer;
  PartPath: string;
begin
  FLock.Acquire;
  try
    if ChunkCount <= 0 then
      Exit(0);
    for I := 0 to ChunkCount - 1 do
    begin
      if not FReceivedChunks.ContainsKey(I) then
        Exit(I);

      // Reconcile with disk to survive restarts/partial cleanup.
      PartPath := TPath.Combine(PartsPath, Format('part_%8.8d.bin', [I]));
      if not TFile.Exists(PartPath) then
        Exit(I);
    end;
    Result := ChunkCount;
  finally
    FLock.Release;
  end;
end;

constructor TReceiveSession.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FCompletedFiles := TDictionary<string, Int64>.Create;
  FChunkFiles := TObjectDictionary<string, TChunkFileState>.Create([doOwnsValues]);
  ExpectedFiles := 0;
  TotalBytes := 0;
  ReceivedFiles := 0;
  ReceivedBytes := 0;
  ProgressMode := pmFiles;
end;

destructor TReceiveSession.Destroy;
var
  ChunkState: TChunkFileState;
begin
  for ChunkState in FChunkFiles.Values do
  begin
    if (ChunkState.PartsPath <> '') and TDirectory.Exists(ChunkState.PartsPath) then
    begin
      try
        TDirectory.Delete(ChunkState.PartsPath, True);
      except
        // ignored
      end;
    end;
  end;
  FChunkFiles.Free;
  FCompletedFiles.Free;
  FLock.Free;
  inherited;
end;

procedure TReceiveSession.AddCompletedFile(const RelativePath: string; const FileSize: Int64);
begin
  FLock.Acquire;
  try
    if not FCompletedFiles.ContainsKey(RelativePath) then
    begin
      FCompletedFiles.Add(RelativePath, FileSize);
      Inc(ReceivedFiles);
      Inc(ReceivedBytes, FileSize);
    end;
  finally
    FLock.Release;
  end;
end;

procedure TReceiveSession.Snapshot(out AReceivedFiles, AExpectedFiles: Integer;
  out AReceivedBytes, ATotalBytes: Int64; out AMode: TProgressMode);
begin
  FLock.Acquire;
  try
    AReceivedFiles := ReceivedFiles;
    AExpectedFiles := ExpectedFiles;
    AReceivedBytes := ReceivedBytes;
    ATotalBytes := TotalBytes;
    AMode := ProgressMode;
  finally
    FLock.Release;
  end;
end;

function TReceiveSession.BeginChunkFile(const RelativePath, TargetPath: string;
  const ExpectedSize: Int64; const ExpectedHash: string; const ChunkCount: Integer;
  const ChunkSize: Int64): TChunkFileState;
var
  Existing: TChunkFileState;
  OldPartsPath: string;
  SameLayout: Boolean;
  I: Integer;
  PartPath: string;
  ExpectedPartSize: Int64;
  ActualPartSize: Int64;
begin
  OldPartsPath := '';

  FLock.Acquire;
  try
    if FChunkFiles.TryGetValue(RelativePath, Existing) then
    begin
      SameLayout :=
        SameText(Existing.TargetPath, TargetPath) and
        SameText(Existing.ExpectedHash, LowerCase(ExpectedHash)) and
        (Existing.ExpectedSize = ExpectedSize) and
        (Existing.ChunkCount = ChunkCount) and
        (Existing.ChunkSize = ChunkSize);

      if SameLayout then
      begin
        Result := Existing;
        Exit;
      end;

      OldPartsPath := Existing.PartsPath;
      FChunkFiles.Remove(RelativePath);
    end;

    Result := TChunkFileState.Create;
    Result.RelativePath := RelativePath;
    Result.TargetPath := TargetPath;
    Result.PartsPath := TargetPath + '.parts';
    Result.ExpectedSize := ExpectedSize;
    Result.ExpectedHash := LowerCase(ExpectedHash);
    Result.ChunkCount := ChunkCount;
    Result.ChunkSize := ChunkSize;

    // Rebuild chunk map from disk so chunk uploads can resume after receiver restart.
    if TDirectory.Exists(Result.PartsPath) then
    begin
      for I := 0 to ChunkCount - 1 do
      begin
        PartPath := TPath.Combine(Result.PartsPath, Format('part_%8.8d.bin', [I]));
        if not TFile.Exists(PartPath) then
          Continue;

        if I < (ChunkCount - 1) then
          ExpectedPartSize := ChunkSize
        else
          ExpectedPartSize := ExpectedSize - Int64(ChunkCount - 1) * ChunkSize;
        if ExpectedPartSize < 0 then
          ExpectedPartSize := 0;

        try
          ActualPartSize := TFile.GetSize(PartPath);
        except
          Continue;
        end;

        if (ActualPartSize = ExpectedPartSize) and (ActualPartSize > 0) then
          Result.MarkChunk(I, ActualPartSize);
      end;
    end;

    FChunkFiles.Add(RelativePath, Result);
  finally
    FLock.Release;
  end;

  if (OldPartsPath <> '') and TDirectory.Exists(OldPartsPath) then
  begin
    try
      TDirectory.Delete(OldPartsPath, True);
    except
      // ignored
    end;
  end;
end;

function TReceiveSession.GetChunkFile(const RelativePath: string): TChunkFileState;
begin
  Result := nil;
  FLock.Acquire;
  try
    if not FChunkFiles.TryGetValue(RelativePath, Result) then
      Result := nil;
  finally
    FLock.Release;
  end;
end;

procedure TReceiveSession.RemoveChunkFile(const RelativePath: string);
var
  State: TChunkFileState;
  PartsPath: string;
begin
  PartsPath := '';

  FLock.Acquire;
  try
    if FChunkFiles.TryGetValue(RelativePath, State) then
    begin
      PartsPath := State.PartsPath;
      FChunkFiles.Remove(RelativePath);
    end;
  finally
    FLock.Release;
  end;

  if (PartsPath <> '') and TDirectory.Exists(PartsPath) then
  begin
    try
      TDirectory.Delete(PartsPath, True);
    except
      // ignored
    end;
  end;
end;

end.
