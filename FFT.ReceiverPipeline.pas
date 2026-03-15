unit FFT.ReceiverPipeline;

interface

uses
  Winapi.Windows, System.SysUtils, System.Classes, System.SyncObjs,
  System.Generics.Collections,
  IdIOHandler, IdGlobal;

type
  TReceiverPipelinePhase = (
    rppIdle,
    rppPrepare,
    rppNetworkReading,
    rppNetworkDone,
    rppDiskWriting,
    rppDiskDone,
    rppCompleted,
    rppFailed
  );

  TReceiverPipelineSignals = class
  private
    FNetworkPhaseOrd: Integer;
    FDiskPhaseOrd: Integer;
    FNetworkBytes: Int64;
    FDiskBytes: Int64;
    FLastNetworkTick: Int64;
    FLastDiskTick: Int64;
    FFailedFlag: Integer;
  public
    constructor Create;
    procedure SetNetworkPhase(const Phase: TReceiverPipelinePhase);
    procedure SetDiskPhase(const Phase: TReceiverPipelinePhase);
    procedure AddNetworkBytes(const Count: Integer);
    procedure AddDiskBytes(const Count: Integer);
    procedure MarkFailed;
    procedure MarkCompleted;
    procedure Snapshot(out NetworkPhase, DiskPhase: TReceiverPipelinePhase;
      out NetworkBytes, DiskBytes: Int64; out LastNetworkTick, LastDiskTick: UInt64;
      out Failed: Boolean);
  end;

  TReceiverFilePipeline = class
  public
    class function ReceiveToFile(const IO: TIdIOHandler; const TotalSize: Int64;
      const TempPath: string; const ReadTimeoutMs: Integer;
      const CancelFlag: PInteger;
      const Signals: TReceiverPipelineSignals;
      out NetworkDurationMs: Int64; out DiskDurationMs: Int64;
      out ErrorText: string): Boolean;
  end;

implementation

type
  TChunkPacket = class
  public
    Data: TBytes;
    Count: Integer;
    IsLast: Boolean;
    IsError: Boolean;
    ErrorText: string;
  end;

const
  PIPELINE_BUFFER_SIZE = 64 * 1024;
  PIPELINE_QUEUE_CAPACITY = 256;

function IsCancelRequested(const CancelFlag: PInteger): Boolean; inline;
begin
  Result := Assigned(CancelFlag) and (CancelFlag^ = 1);
end;

function PushPacketWithCancel(const Queue: TThreadedQueue<TChunkPacket>;
  const Pkt: TChunkPacket; const CancelFlag: PInteger; const AbortFlag: PInteger): Boolean;
var
  PushRes: TWaitResult;
begin
  Result := False;
  if (not Assigned(Queue)) or (not Assigned(Pkt)) then
    Exit;

  while True do
  begin
    if Assigned(AbortFlag) and (TInterlocked.CompareExchange(AbortFlag^, 0, 0) <> 0) then
      Exit(False);
    if IsCancelRequested(CancelFlag) then
      Exit(False);

    PushRes := Queue.PushItem(Pkt);
    if PushRes = wrSignaled then
      Exit(True);
    if PushRes <> wrTimeout then
      Exit(False);
  end;
end;

constructor TReceiverPipelineSignals.Create;
var
  NowTick: Int64;
begin
  inherited Create;
  NowTick := Int64(GetTickCount64);
  FNetworkPhaseOrd := Ord(rppIdle);
  FDiskPhaseOrd := Ord(rppIdle);
  FNetworkBytes := 0;
  FDiskBytes := 0;
  FLastNetworkTick := NowTick;
  FLastDiskTick := NowTick;
  FFailedFlag := 0;
end;

procedure TReceiverPipelineSignals.SetNetworkPhase(const Phase: TReceiverPipelinePhase);
begin
  TInterlocked.Exchange(FNetworkPhaseOrd, Ord(Phase));
  TInterlocked.Exchange(FLastNetworkTick, Int64(GetTickCount64));
end;

procedure TReceiverPipelineSignals.SetDiskPhase(const Phase: TReceiverPipelinePhase);
begin
  TInterlocked.Exchange(FDiskPhaseOrd, Ord(Phase));
  TInterlocked.Exchange(FLastDiskTick, Int64(GetTickCount64));
end;

procedure TReceiverPipelineSignals.AddNetworkBytes(const Count: Integer);
begin
  if Count > 0 then
    TInterlocked.Add(FNetworkBytes, Count);
  TInterlocked.Exchange(FLastNetworkTick, Int64(GetTickCount64));
end;

procedure TReceiverPipelineSignals.AddDiskBytes(const Count: Integer);
begin
  if Count > 0 then
    TInterlocked.Add(FDiskBytes, Count);
  TInterlocked.Exchange(FLastDiskTick, Int64(GetTickCount64));
end;

procedure TReceiverPipelineSignals.MarkFailed;
begin
  TInterlocked.Exchange(FFailedFlag, 1);
  SetNetworkPhase(rppFailed);
  SetDiskPhase(rppFailed);
end;

procedure TReceiverPipelineSignals.MarkCompleted;
begin
  SetNetworkPhase(rppCompleted);
  SetDiskPhase(rppCompleted);
end;

procedure TReceiverPipelineSignals.Snapshot(out NetworkPhase,
  DiskPhase: TReceiverPipelinePhase; out NetworkBytes, DiskBytes: Int64;
  out LastNetworkTick, LastDiskTick: UInt64; out Failed: Boolean);
var
  NetOrd: Integer;
  DiskOrd: Integer;
begin
  NetOrd := TInterlocked.CompareExchange(FNetworkPhaseOrd, 0, 0);
  DiskOrd := TInterlocked.CompareExchange(FDiskPhaseOrd, 0, 0);
  if NetOrd < Ord(Low(TReceiverPipelinePhase)) then
    NetOrd := Ord(rppIdle)
  else if NetOrd > Ord(High(TReceiverPipelinePhase)) then
    NetOrd := Ord(rppFailed);
  if DiskOrd < Ord(Low(TReceiverPipelinePhase)) then
    DiskOrd := Ord(rppIdle)
  else if DiskOrd > Ord(High(TReceiverPipelinePhase)) then
    DiskOrd := Ord(rppFailed);

  NetworkPhase := TReceiverPipelinePhase(NetOrd);
  DiskPhase := TReceiverPipelinePhase(DiskOrd);
  NetworkBytes := TInterlocked.Add(FNetworkBytes, 0);
  DiskBytes := TInterlocked.Add(FDiskBytes, 0);
  LastNetworkTick := UInt64(TInterlocked.Add(FLastNetworkTick, 0));
  LastDiskTick := UInt64(TInterlocked.Add(FLastDiskTick, 0));
  Failed := TInterlocked.CompareExchange(FFailedFlag, 0, 0) = 1;
end;

class function TReceiverFilePipeline.ReceiveToFile(const IO: TIdIOHandler;
  const TotalSize: Int64; const TempPath: string; const ReadTimeoutMs: Integer;
  const CancelFlag: PInteger;
  const Signals: TReceiverPipelineSignals; out NetworkDurationMs,
  DiskDurationMs: Int64; out ErrorText: string): Boolean;
var
  Queue: TThreadedQueue<TChunkPacket>;
  NetThread: TThread;
  DiskThread: TThread;
  StateLock: TCriticalSection;
  NetError: string;
  DiskError: string;
  NetMs: Int64;
  DiskMs: Int64;
  AbortFlag: Integer;
  DrainPkt: TChunkPacket;
  DrainQueueSize: Integer;
begin
  Result := False;
  ErrorText := '';
  NetworkDurationMs := 0;
  DiskDurationMs := 0;

  if not Assigned(IO) then
  begin
    ErrorText := 'IO handler is not assigned.';
    Exit;
  end;
  if TotalSize < 0 then
  begin
    ErrorText := 'Invalid stream size.';
    Exit;
  end;

  if Assigned(Signals) then
  begin
    Signals.SetNetworkPhase(rppPrepare);
    Signals.SetDiskPhase(rppPrepare);
  end;

  Queue := TThreadedQueue<TChunkPacket>.Create(PIPELINE_QUEUE_CAPACITY, 100, 100);
  StateLock := TCriticalSection.Create;
  NetThread := nil;
  DiskThread := nil;
  NetError := '';
  DiskError := '';
  NetMs := 0;
  DiskMs := 0;
  AbortFlag := 0;
  try
    NetThread := TThread.CreateAnonymousThread(
      procedure
      var
        Remaining: Int64;
        ToRead: Integer;
        IdBuf: TIdBytes;
        Pkt: TChunkPacket;
        StartTick: UInt64;
      begin
        StartTick := GetTickCount64;
        try
          IO.ReadTimeout := ReadTimeoutMs;
          Remaining := TotalSize;
          SetLength(IdBuf, PIPELINE_BUFFER_SIZE);
          if Assigned(Signals) then
            Signals.SetNetworkPhase(rppNetworkReading);

          while Remaining > 0 do
          begin
            if IsCancelRequested(CancelFlag) then
              raise Exception.Create('Transfer interrupted by receiver breakpoint/restart.');
            if TInterlocked.CompareExchange(AbortFlag, 0, 0) <> 0 then
              raise Exception.Create('Network pipeline aborted.');

            if Remaining > PIPELINE_BUFFER_SIZE then
              ToRead := PIPELINE_BUFFER_SIZE
            else
              ToRead := Integer(Remaining);

            IO.ReadBytes(IdBuf, ToRead, False);

            Pkt := TChunkPacket.Create;
            Pkt.Count := ToRead;
            SetLength(Pkt.Data, ToRead);
            if ToRead > 0 then
              Move(IdBuf[0], Pkt.Data[0], ToRead);
            if not PushPacketWithCancel(Queue, Pkt, CancelFlag, @AbortFlag) then
            begin
              Pkt.Free;
              raise Exception.Create('Network pipeline queue push failed.');
            end;
            if Assigned(Signals) then
              Signals.AddNetworkBytes(ToRead);

            Dec(Remaining, ToRead);
          end;

          Pkt := TChunkPacket.Create;
          Pkt.IsLast := True;
          if not PushPacketWithCancel(Queue, Pkt, CancelFlag, @AbortFlag) then
            Pkt.Free;
          if Assigned(Signals) then
            Signals.SetNetworkPhase(rppNetworkDone);
        except
          on E: Exception do
          begin
            Pkt := TChunkPacket.Create;
            Pkt.IsError := True;
            Pkt.ErrorText := E.Message;
            if not PushPacketWithCancel(Queue, Pkt, CancelFlag, @AbortFlag) then
              Pkt.Free;

            StateLock.Acquire;
            try
              NetError := E.Message;
            finally
              StateLock.Release;
            end;
            TInterlocked.Exchange(AbortFlag, 1);
            if Assigned(Signals) then
              Signals.MarkFailed;
          end;
        end;

        StateLock.Acquire;
        try
          NetMs := Int64(GetTickCount64 - StartTick);
        finally
          StateLock.Release;
        end;
      end);

    DiskThread := TThread.CreateAnonymousThread(
      procedure
      var
        Stream: TFileStream;
        WaitRes: TWaitResult;
        QueueSize: Integer;
        Pkt: TChunkPacket;
        StartTick: UInt64;
        LocalDiskFailed: Boolean;
      begin
        StartTick := GetTickCount64;
        LocalDiskFailed := False;
        Stream := nil;
        try
          try
            Stream := TFileStream.Create(TempPath, fmCreate);
            if Assigned(Signals) then
              Signals.SetDiskPhase(rppDiskWriting);

            while True do
            begin
              WaitRes := Queue.PopItem(QueueSize, Pkt);
              if WaitRes <> wrSignaled then
              begin
                if IsCancelRequested(CancelFlag) then
                begin
                  TInterlocked.Exchange(AbortFlag, 1);
                  StateLock.Acquire;
                  try
                    if DiskError = '' then
                      DiskError := 'Transfer interrupted by receiver breakpoint/restart.';
                  finally
                    StateLock.Release;
                  end;
                  if Assigned(Signals) then
                    Signals.MarkFailed;
                  Break;
                end;
                if (WaitRes = wrTimeout) and (TInterlocked.CompareExchange(AbortFlag, 0, 0) = 0) then
                  Continue;
                if WaitRes <> wrTimeout then
                begin
                  TInterlocked.Exchange(AbortFlag, 1);
                  StateLock.Acquire;
                  try
                    if DiskError = '' then
                      DiskError := 'Disk pipeline queue pop failed.';
                  finally
                    StateLock.Release;
                  end;
                  if Assigned(Signals) then
                    Signals.MarkFailed;
                end;
                Break;
              end;

              try
                if not Assigned(Pkt) then
                  Continue;

                if Pkt.IsError then
                begin
                  if not LocalDiskFailed then
                  begin
                    StateLock.Acquire;
                    try
                      if DiskError = '' then
                        DiskError := 'Network pipeline error: ' + Pkt.ErrorText;
                    finally
                      StateLock.Release;
                    end;
                  end;
                  if Assigned(Signals) then
                    Signals.MarkFailed;
                  Break;
                end;

                if Pkt.IsLast then
                begin
                  if Assigned(Signals) then
                    Signals.SetDiskPhase(rppDiskDone);
                  Break;
                end;

                if (not LocalDiskFailed) and (Pkt.Count > 0) then
                begin
                  if IsCancelRequested(CancelFlag) then
                  begin
                    TInterlocked.Exchange(AbortFlag, 1);
                    StateLock.Acquire;
                    try
                      if DiskError = '' then
                        DiskError := 'Transfer interrupted by receiver breakpoint/restart.';
                    finally
                      StateLock.Release;
                    end;
                    if Assigned(Signals) then
                      Signals.MarkFailed;
                    Break;
                  end;
                  try
                    Stream.WriteBuffer(Pkt.Data[0], Pkt.Count);
                    if Assigned(Signals) then
                      Signals.AddDiskBytes(Pkt.Count);
                  except
                    on E: Exception do
                    begin
                      LocalDiskFailed := True;
                      TInterlocked.Exchange(AbortFlag, 1);
                      StateLock.Acquire;
                      try
                        if DiskError = '' then
                          DiskError := E.Message;
                      finally
                        StateLock.Release;
                      end;
                      if Assigned(Signals) then
                        Signals.MarkFailed;
                    end;
                  end;
                end;
              finally
                Pkt.Free;
              end;
            end;
          except
            on E: Exception do
            begin
              TInterlocked.Exchange(AbortFlag, 1);
              StateLock.Acquire;
              try
                if DiskError = '' then
                  DiskError := E.Message;
              finally
                StateLock.Release;
              end;
              if Assigned(Signals) then
                Signals.MarkFailed;
            end;
          end;
        finally
          Stream.Free;
          StateLock.Acquire;
          try
            DiskMs := Int64(GetTickCount64 - StartTick);
          finally
            StateLock.Release;
          end;
        end;
      end);

    NetThread.FreeOnTerminate := False;
    DiskThread.FreeOnTerminate := False;
    NetThread.Start;
    DiskThread.Start;

    NetThread.WaitFor;
    DiskThread.WaitFor;

    StateLock.Acquire;
    try
      NetworkDurationMs := NetMs;
      DiskDurationMs := DiskMs;
      if NetError <> '' then
        ErrorText := NetError
      else if DiskError <> '' then
        ErrorText := DiskError;
    finally
      StateLock.Release;
    end;

    Result := ErrorText = '';
    if Assigned(Signals) then
    begin
      if Result then
        Signals.MarkCompleted
      else
        Signals.MarkFailed;
    end;
  finally
    if Assigned(NetThread) then
      NetThread.Free;
    if Assigned(DiskThread) then
      DiskThread.Free;

    while Queue.PopItem(DrainQueueSize, DrainPkt) = wrSignaled do
      DrainPkt.Free;
    Queue.Free;
    StateLock.Free;
  end;
end;

end.
