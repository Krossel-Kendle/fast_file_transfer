unit FFT.Control;

interface

uses
  Winapi.Windows, System.SysUtils, System.SyncObjs, System.Generics.Collections,
  FFT.ReceiverPipeline;

type
  TPipelineStatusSnapshot = record
    ActiveCount: Integer;
    TotalReadBytes: Int64;
    TotalWrittenBytes: Int64;
    DominantNetworkPhase: TReceiverPipelinePhase;
    DominantDiskPhase: TReceiverPipelinePhase;
    LastNetworkTick: UInt64;
    LastDiskTick: UInt64;
  end;

  TReceiverPipelineRegistry = class
  private
    FLock: TCriticalSection;
    FSignals: TObjectDictionary<Integer, TReceiverPipelineSignals>;
    FNextId: Integer;
  public
    constructor Create;
    destructor Destroy; override;
    function RegisterSignals(const Signals: TReceiverPipelineSignals): Integer;
    procedure UnregisterSignals(const SignalId: Integer);
    procedure Snapshot(out Data: TPipelineStatusSnapshot);
  end;

  TSenderControlHeartbeat = class
  private
    FLock: TCriticalSection;
    FLastOkTick: Int64;
    FLastSeenTick: Int64;
    FLastError: string;
  public
    constructor Create;
    destructor Destroy; override;
    procedure Reset;
    procedure MarkProbeOk;
    procedure MarkProbeFail(const ErrorText: string);
    function IsHealthy(const MaxSilenceMs: UInt64): Boolean;
    function LastOkAgeMs: Int64;
    function LastError: string;
  end;

function PipelinePhaseToText(const Phase: TReceiverPipelinePhase): string;

implementation

function PipelinePhaseToText(const Phase: TReceiverPipelinePhase): string;
begin
  case Phase of
    rppIdle: Result := 'IDLE';
    rppPrepare: Result := 'PREPARE';
    rppNetworkReading: Result := 'NET_READING';
    rppNetworkDone: Result := 'NET_DONE';
    rppDiskWriting: Result := 'DISK_WRITING';
    rppDiskDone: Result := 'DISK_DONE';
    rppCompleted: Result := 'COMPLETED';
    rppFailed: Result := 'FAILED';
  else
    Result := 'UNKNOWN';
  end;
end;

constructor TReceiverPipelineRegistry.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FSignals := TObjectDictionary<Integer, TReceiverPipelineSignals>.Create([doOwnsValues]);
  FNextId := 0;
end;

destructor TReceiverPipelineRegistry.Destroy;
begin
  FSignals.Free;
  FLock.Free;
  inherited;
end;

function TReceiverPipelineRegistry.RegisterSignals(
  const Signals: TReceiverPipelineSignals): Integer;
begin
  if not Assigned(Signals) then
    Exit(0);

  FLock.Acquire;
  try
    Inc(FNextId);
    if FNextId <= 0 then
      FNextId := 1;
    Result := FNextId;
    FSignals.Add(Result, Signals);
  finally
    FLock.Release;
  end;
end;

procedure TReceiverPipelineRegistry.UnregisterSignals(const SignalId: Integer);
begin
  if SignalId <= 0 then
    Exit;

  FLock.Acquire;
  try
    FSignals.Remove(SignalId);
  finally
    FLock.Release;
  end;
end;

procedure TReceiverPipelineRegistry.Snapshot(out Data: TPipelineStatusSnapshot);
var
  Signals: TReceiverPipelineSignals;
  NetPhase: TReceiverPipelinePhase;
  DiskPhase: TReceiverPipelinePhase;
  ReadBytes: Int64;
  WrittenBytes: Int64;
  LastNet: UInt64;
  LastDisk: UInt64;
  FailedFlag: Boolean;
  function PhasePriority(const Phase: TReceiverPipelinePhase): Integer;
  begin
    case Phase of
      rppNetworkReading, rppDiskWriting: Result := 6;
      rppPrepare: Result := 5;
      rppNetworkDone, rppDiskDone: Result := 4;
      rppCompleted: Result := 3;
      rppFailed: Result := 2;
      rppIdle: Result := 1;
    else
      Result := 0;
    end;
  end;
begin
  Data.ActiveCount := 0;
  Data.TotalReadBytes := 0;
  Data.TotalWrittenBytes := 0;
  Data.DominantNetworkPhase := rppIdle;
  Data.DominantDiskPhase := rppIdle;
  Data.LastNetworkTick := 0;
  Data.LastDiskTick := 0;

  FLock.Acquire;
  try
    Data.ActiveCount := FSignals.Count;
    for Signals in FSignals.Values do
    begin
      Signals.Snapshot(NetPhase, DiskPhase, ReadBytes, WrittenBytes, LastNet, LastDisk, FailedFlag);
      Inc(Data.TotalReadBytes, ReadBytes);
      Inc(Data.TotalWrittenBytes, WrittenBytes);

      if PhasePriority(NetPhase) > PhasePriority(Data.DominantNetworkPhase) then
        Data.DominantNetworkPhase := NetPhase;
      if PhasePriority(DiskPhase) > PhasePriority(Data.DominantDiskPhase) then
        Data.DominantDiskPhase := DiskPhase;

      if LastNet > Data.LastNetworkTick then
        Data.LastNetworkTick := LastNet;
      if LastDisk > Data.LastDiskTick then
        Data.LastDiskTick := LastDisk;
    end;
  finally
    FLock.Release;
  end;
end;

constructor TSenderControlHeartbeat.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FLastOkTick := 0;
  FLastSeenTick := 0;
  FLastError := '';
end;

destructor TSenderControlHeartbeat.Destroy;
begin
  FLock.Free;
  inherited;
end;

procedure TSenderControlHeartbeat.Reset;
begin
  FLock.Acquire;
  try
    FLastOkTick := 0;
    FLastSeenTick := 0;
    FLastError := '';
  finally
    FLock.Release;
  end;
end;

procedure TSenderControlHeartbeat.MarkProbeOk;
begin
  FLock.Acquire;
  try
    FLastSeenTick := Int64(GetTickCount64);
    FLastOkTick := FLastSeenTick;
    FLastError := '';
  finally
    FLock.Release;
  end;
end;

procedure TSenderControlHeartbeat.MarkProbeFail(const ErrorText: string);
begin
  FLock.Acquire;
  try
    FLastSeenTick := Int64(GetTickCount64);
    FLastError := Trim(ErrorText);
  finally
    FLock.Release;
  end;
end;

function TSenderControlHeartbeat.IsHealthy(const MaxSilenceMs: UInt64): Boolean;
var
  LastOk: UInt64;
  NowTick: UInt64;
begin
  FLock.Acquire;
  try
    LastOk := UInt64(FLastOkTick);
  finally
    FLock.Release;
  end;

  if LastOk = 0 then
    Exit(False);

  NowTick := GetTickCount64;
  Result := (NowTick >= LastOk) and ((NowTick - LastOk) <= MaxSilenceMs);
end;

function TSenderControlHeartbeat.LastOkAgeMs: Int64;
var
  LastOk: UInt64;
  NowTick: UInt64;
begin
  FLock.Acquire;
  try
    LastOk := UInt64(FLastOkTick);
  finally
    FLock.Release;
  end;

  if LastOk = 0 then
    Exit(-1);

  NowTick := GetTickCount64;
  if NowTick < LastOk then
    Exit(0);
  Result := Int64(NowTick - LastOk);
end;

function TSenderControlHeartbeat.LastError: string;
begin
  FLock.Acquire;
  try
    Result := FLastError;
  finally
    FLock.Release;
  end;
end;

end.
