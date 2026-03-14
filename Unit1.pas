unit Unit1;

interface

uses
  Winapi.Windows, Winapi.Messages, System.SysUtils, System.Variants, System.Classes,
  System.JSON, System.IOUtils, System.Hash, System.Generics.Collections, System.SyncObjs,
  System.IniFiles,
  Vcl.Graphics, Vcl.Controls, Vcl.Forms, Vcl.Dialogs, Vcl.StdCtrls, Vcl.ComCtrls,
  Vcl.FileCtrl, IdBaseComponent, IdComponent, IdCustomTCPServer, IdTCPServer, IdContext,
  IdGlobal, IdTCPClient, IdIOHandler, IdIOHandlerSocket, IdException, IdSchedulerOfThreadPool,
  Vcl.ExtCtrls;

type
  TProgressMode = (pmFiles, pmBytes);
  TParallelRunMode = (prNone, prMinimal, prSoft, prMedium, prMoreParallel, prHyperParallel);

const
  RECEIVER_MAX_CONNECTIONS = 512;
  RECEIVER_LISTEN_QUEUE = 12000;
  RECEIVER_PAUSE_CONNECTION_THRESHOLD = 450;
  RECEIVER_CONNECTION_PRESSURE_PAUSE_MS = 10 * 1000;
  RECEIVER_HANDSHAKE_TIMEOUT_MS = 500;
  RECEIVER_CONTROL_TIMEOUT_MS = 1500;
  RECEIVER_WORKER_POOL_SIZE = 16;
  RECEIVER_WORKER_MAX_THREADS = 64;
  RECEIVER_PIN_ACTIVE_SENDER_IP = False;
  THROTTLE_UPSHIFT_DELAY_MS: UInt64 = 5 * 1000;
  RECEIVER_EMERGENCY_SCORE = 12;
  RECEIVER_EMERGENCY_PAUSE_MS = 10 * 1000;
  SENDER_PAUSE_COOLDOWN_MS: UInt64 = 5 * 1000;
  SENDER_CONNECT_TIMEOUT_MS = 15 * 1000;
  SENDER_FILESYNC_ACK_TIMEOUT_MIN_MS = 10 * 1000;
  SENDER_FILESYNC_ACK_TIMEOUT_MAX_MS = 60 * 1000;
  FILESYNC_HASH_BYTES_PER_SEC_EST: Int64 = 20 * 1024 * 1024; // 20 MB/s
  SENDER_BREAKPOINT_PROBE_INTERVAL_MS = 100;
  SENDER_BREAKPOINT_WAIT_MS = 2 * 1000;
  STREAM_SPEED_BITS_PER_SEC: Int64 = 10 * 1000 * 1000; // 10 Mbit/s per stream
  CHUNK_THRESHOLD_BYTES: Int64 = 50 * 1024 * 1024;     // 50 MB
  CHUNK_SIZE_BYTES: Int64 = 16 * 1024 * 1024;          // 16 MB

type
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

  TForm1 = class(TForm)
    pcModes: TPageControl;
    tsReceiver: TTabSheet;
    tsSender: TTabSheet;
    lblSaveTo: TLabel;
    lblConnectionPort: TLabel;
    edtSaveTo: TEdit;
    btnBrowseSaveTo: TButton;
    edtConnectionPort: TEdit;
    btnToggleReceive: TButton;
    chkEnableDebugLog: TCheckBox;
    chkEnableSlowDisk: TCheckBox;
    chkDisablePauseWhenThrottling: TCheckBox;
    chkDisableHashVerify: TCheckBox;
    lblReadFrom: TLabel;
    lblReceiverIP: TLabel;
    lblReceiverPort: TLabel;
    lblParallelRun: TLabel;
    edtReadFrom: TEdit;
    btnBrowseReadFrom: TButton;
    edtReceiverIP: TEdit;
    edtReceiverPort: TEdit;
    btnStartTransfer: TButton;
    btnBreakTransfer: TButton;
    lblThrottleStatus: TLabel;
    chkChunkLargeFiles: TCheckBox;
    rgParallelRun: TRadioGroup;
    lblParallelRunHint: TLabel;
    lblStatus: TLabel;
    lblSenderProgress: TLabel;
    pbSender: TProgressBar;
    lblReceiverProgress: TLabel;
    pbReceiver: TProgressBar;
    procedure FormCreate(Sender: TObject);
    procedure FormDestroy(Sender: TObject);
    procedure btnBrowseSaveToClick(Sender: TObject);
    procedure btnToggleReceiveClick(Sender: TObject);
    procedure btnBrowseReadFromClick(Sender: TObject);
    procedure btnStartTransferClick(Sender: TObject);
    procedure btnBreakTransferClick(Sender: TObject);
    procedure chkEnableDebugLogClick(Sender: TObject);
    procedure chkEnableSlowDiskClick(Sender: TObject);
    procedure chkDisablePauseWhenThrottlingClick(Sender: TObject);
    procedure chkDisableHashVerifyClick(Sender: TObject);
  private
    FServer: TIdTCPServer;
    FReceiverSavePath: string;
    FSessionsLock: TCriticalSection;
    FReceiveSessions: TObjectDictionary<string, TReceiveSession>;
    FLogLock: TCriticalSection;
    FStatusLock: TCriticalSection;
    FCurrentSendingFile: string;
    FCurrentReceivingFile: string;
    FSenderFinalMessage: string;
    FSenderWorking: Boolean;
    FReceiverRunning: Boolean;
    FSenderCancelFlag: Integer;
    FSenderThread: TThread;
    FSenderProgressMode: TProgressMode;
    FSenderTotalFiles: Integer;
    FSenderTotalBytes: Int64;
    FSenderDoneFiles: Integer;
    FSenderDoneBytes: Int64;
    FActiveReceiveSessionId: string;
    FSenderChunkLargeFiles: Boolean;
    FSenderParallelMode: TParallelRunMode;
    FSenderThrottleLock: TCriticalSection;
    FSenderAdaptiveLimitMode: TParallelRunMode;
    FSenderAdaptiveReason: string;
    FSenderLastThrottleDownTick: UInt64;
    FSenderPauseUntilTick: UInt64;
    FSenderPauseCooldownUntilTick: UInt64;
    FSenderWorkerSlotsLock: TCriticalSection;
    FSenderActiveWorkers: Integer;
    FDebugLogFlag: Integer;
    FStatusRefreshQueued: Integer;
    FReceiverProgressQueued: Integer;
    FSettingsFilePath: string;
    FLoadingSettings: Boolean;
    FReceiverThrottleLock: TCriticalSection;
    FReceiverDiskScore: Integer;
    FReceiverNetworkScore: Integer;
    FReceiverParallelLimit: TParallelRunMode;
    FReceiverLastDiskDurationMs: Int64;
    FReceiverSlowDiskFlag: Integer;
    FReceiverDisablePauseFlag: Integer;
    FReceiverDisableHashVerifyFlag: Integer;
    FReceiverExecuteActive: Integer;
    FReceiverExecutePeak: Integer;
    FReceiverPeerLock: TCriticalSection;
    FActiveSenderPeerIP: string;
    FReceiverRestartPending: Integer;

    procedure InitServer;
    procedure AttachSettingsHandlers;
    procedure LoadSettings;
    procedure SaveSettings;
    procedure SettingChanged(Sender: TObject);
    function ParallelRunModeToWire(const Mode: TParallelRunMode): string;
    function ParallelRunModeToCaption(const Mode: TParallelRunMode): string;
    function TryParseWireParallelMode(const S: string; out Mode: TParallelRunMode): Boolean;
    function GetEffectiveParallelMode: TParallelRunMode;
    function BuildThrottleStatusCaption(const ReceiverLimit, UserMode: TParallelRunMode;
      const ReasonValue: string; const IsReset: Boolean): string;
    procedure UpdateThrottleStatusCaption(const CaptionText: string);
    procedure SchedulePauseStatusRefresh(const RequestedPauseUntil: UInt64);
    procedure ResetSenderAdaptiveParallel;
    procedure ApplyReceiverParallelHintFromAck(const AckLine: string);
    function AcquireSenderWorkerSlot(const TotalFileCount: Integer): Boolean;
    procedure ReleaseSenderWorkerSlot;
    function WaitForSenderPauseIfNeeded: Boolean;
    function ScoreToReceiverLimit(const Score: Integer): TParallelRunMode;
    procedure UpdateReceiverPerformanceSample(const IsDiskSample: Boolean; const Bytes,
      DurationMs: Int64);
    procedure GetReceiverParallelHint(out ParallelHint, ThrottleReason: string;
      out PauseMs: Integer);
    procedure StartServer;
    procedure StopServer;
    procedure ServerExecute(AContext: TIdContext);
    procedure HandleBeginCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleProbeCommand(const IO: TIdIOHandler);
    procedure HandleBreakpointCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleFileSyncCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleChunkBeginCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleChunkPartCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleChunkFinalizeCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleFileCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure HandleCompleteCommand(const Header: TJSONObject; const IO: TIdIOHandler);
    procedure SendAck(const IO: TIdIOHandler; const Ok: Boolean; const MessageText: string;
      const ActionText: string = '');

    procedure BuildTransferPlan(const RootPath: string; out Directories: TArray<string>;
      out Files: TArray<TFileTransferItem>; out TotalBytes: Int64);
    function DetermineThreadCount(const FileCount: Integer; const ParallelMode: TParallelRunMode): Integer;
    function GetBreakpointIntervalUnits(const ParallelMode: TParallelRunMode): Integer;
    function GetBreakpointUnitsForItem(const Item: TFileTransferItem): Integer;
    function DetermineChunkThreadCount(const ChunkCount: Integer;
      const ParallelMode: TParallelRunMode): Integer;
    procedure RunSenderTransfer(const SourceDir, Host: string; const Port: Integer;
      const ParallelMode: TParallelRunMode);
    procedure SenderWorker(const Queue: TThreadedQueue<Integer>;
      const Files: TArray<TFileTransferItem>; const Host: string; const Port: Integer;
      const SessionId: string; const FailedIndexes: TList<Integer>;
      const FailedErrorMap: TDictionary<Integer, string>; const FailedLock: TCriticalSection;
      const SuccessMap: TDictionary<Integer, Byte>; const SuccessLock: TCriticalSection;
      const SuccessCounter: PInteger; const FailedCounter: PInteger;
      const SuccessUnitsCounter: PInt64);
    function SendBegin(const Host: string; const Port: Integer; const SessionId, RootName: string;
      const Directories: TArray<string>; const FileCount: Integer; const TotalBytes: Int64;
      const ProgressMode: TProgressMode; out ErrorText: string): Boolean;
    function SendComplete(const Host: string; const Port: Integer; const SessionId: string;
      const SuccessCount, TotalCount: Integer; const Cancelled: Boolean;
      const MessageText: string; out ErrorText: string): Boolean;
    function SendSingleFileWithRetry(const Host: string; const Port: Integer;
      const SessionId: string; const Item: TFileTransferItem; const MaxRetries: Integer;
      out ErrorText: string): Boolean;
    function SendChunkedFileOnce(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; const FileHash: string; out ErrorText: string): Boolean;
    function SendChunkBegin(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; const FileHash: string; const ChunkCount: Integer;
      const ChunkSize: Int64; out ErrorText: string): Boolean;
    function SendChunkPartWithRetry(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; const Chunk: TChunkTransferItem; const MaxRetries: Integer;
      out ErrorText: string): Boolean;
    function SendChunkPartOnce(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; const Chunk: TChunkTransferItem; out ErrorText: string): Boolean;
    function SendChunkFinalize(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; out ErrorText: string): Boolean;
    function QueryFileSync(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; const FileHash: string; out ShouldSkip: Boolean;
      out ErrorText: string): Boolean;
    function SendSingleFileOnce(const Host: string; const Port: Integer; const SessionId: string;
      const Item: TFileTransferItem; const FileHash: string; out ErrorText: string): Boolean;
    function SendProbe(const Host: string; const Port: Integer; out ErrorText: string): Boolean;
    function SendBreakpoint(const Host: string; const Port: Integer; const SessionId: string;
      out ErrorText: string): Boolean;
    function PerformReceiverBreakpoint(const Host: string; const Port: Integer;
      const SessionId: string; out ErrorText: string): Boolean;
    function NeedBreakpointFromWaveErrors(const FailedIndexes: TList<Integer>;
      const FailedErrorMap: TDictionary<Integer, string>): Boolean;
    function ParseAckLine(const AckLine: string; out Ok: Boolean; out MessageText: string): Boolean;
    function ParseAckLineEx(const AckLine: string; out Ok: Boolean; out MessageText: string;
      out ActionText: string): Boolean;
    function GetReceiverFileReadTimeoutMs(const FileSize: Int64): Integer;
    function GetFileSyncAckTimeoutMs(const FileSize: Int64): Integer;
    function IsFileSyncFallbackError(const ErrorText: string): Boolean;
    function IsHashVerifyDisabled: Boolean;
    function GetRetryDelayMs(const Attempt: Integer; const LastError: string): Integer;

    procedure UpdateSenderProgressUI;
    procedure UpdateReceiverProgressUI;
    procedure ReceiverSessionStartedUI;
    procedure ReceiverSessionCompletedUI;
    procedure SenderTransferFinishedUI;
    procedure SetSendingFile(const RelativePath: string);
    procedure SetReceivingFile(const RelativePath: string);
    procedure QueueStatusRefresh;
    procedure QueueReceiverProgressUpdate;
    procedure RefreshCombinedStatus;
    procedure SetSenderButtonsState(const IsTransferring: Boolean);
    procedure ResetSenderProgress;
    procedure ResetReceiverProgress;

    procedure LogError(const Msg: string);
    procedure DebugLog(const Msg: string);
    procedure QueueReceiverServerRestart;
    function GetPeerIP(const IO: TIdIOHandler): string;
    function IsReceiverPeerAllowed(const PeerIP: string): Boolean;
    procedure SetActiveSenderPeerIP(const PeerIP: string);

    function TryParsePort(const Text: string; out Port: Integer): Boolean;
    function GetProgressModeName(const Mode: TProgressMode): string;
    function GetSelectedParallelRunMode: TParallelRunMode;
    function IsChunkModeForFile(const Item: TFileTransferItem): Boolean;
    function PathToProtocol(const RelativePath: string): string;
    function ProtocolToPath(const RelativePath: string): string;
    function IsSafeRelativePath(const RelativePath: string): Boolean;
    function GetSession(const SessionId: string): TReceiveSession;
    procedure UpsertSession(const SessionId: string; const RootFolderName: string;
      const BasePath: string; const ExpectedFiles: Integer; const TotalBytes: Int64;
      const ProgressMode: TProgressMode);
    function BuildFailureMessage(const Errors: TStringList; const SuccessCount, FailedCount,
      TotalCount: Integer; const Cancelled: Boolean): string;
    function GetFailedTransfersFilePath: string;
    procedure SaveFailedTransfersFile(const SessionId: string;
      const FailedIndexes: TArray<Integer>; const Files: TArray<TFileTransferItem>;
      const FailedErrorMap: TDictionary<Integer, string>);
    procedure ClearFailedTransfersFile;
  public
  end;

var
  Form1: TForm1;

implementation

{$R *.dfm}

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

constructor TChunkFileState.Create;
begin
  inherited Create;
  FLock := TCriticalSection.Create;
  FReceivedChunks := TDictionary<Integer, Int64>.Create;
  ChunkCount := 0;
  ChunkSize := 0;
  ExpectedSize := 0;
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
begin
  OldPartsPath := '';

  FLock.Acquire;
  try
    if FChunkFiles.TryGetValue(RelativePath, Existing) then
    begin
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

procedure TForm1.FormCreate(Sender: TObject);
var
  BasePath: string;
begin
  FSessionsLock := TCriticalSection.Create;
  FReceiveSessions := TObjectDictionary<string, TReceiveSession>.Create([doOwnsValues]);
  FLogLock := TCriticalSection.Create;
  FStatusLock := TCriticalSection.Create;
  FSenderThrottleLock := TCriticalSection.Create;
  FSenderWorkerSlotsLock := TCriticalSection.Create;
  FReceiverThrottleLock := TCriticalSection.Create;
  FReceiverPeerLock := TCriticalSection.Create;
  FSenderCancelFlag := 0;
  FSenderWorking := False;
  FReceiverRunning := False;
  FSenderFinalMessage := '';
  FSenderChunkLargeFiles := False;
  FSenderParallelMode := prMedium;
  FSenderAdaptiveLimitMode := prHyperParallel;
  FSenderAdaptiveReason := 'NONE';
  FSenderLastThrottleDownTick := 0;
  FSenderPauseUntilTick := 0;
  FSenderPauseCooldownUntilTick := 0;
  FSenderActiveWorkers := 0;
  FDebugLogFlag := 0;
  FStatusRefreshQueued := 0;
  FReceiverProgressQueued := 0;
  FLoadingSettings := False;
  FReceiverDiskScore := 0;
  FReceiverNetworkScore := 0;
  FReceiverParallelLimit := prHyperParallel;
  FReceiverLastDiskDurationMs := 0;
  FReceiverSlowDiskFlag := 0;
  FReceiverDisablePauseFlag := 0;
  FReceiverDisableHashVerifyFlag := 0;
  FReceiverExecuteActive := 0;
  FReceiverExecutePeak := 0;
  FActiveSenderPeerIP := '';
  FReceiverRestartPending := 0;
  FSenderThread := nil;

  BasePath := TPath.GetDirectoryName(ParamStr(0));
  FSettingsFilePath := TPath.Combine(BasePath, 'settings.ini');
  edtSaveTo.Text := TPath.Combine(BasePath, 'received');
  System.SysUtils.ForceDirectories(edtSaveTo.Text);
  edtReadFrom.Text := '';
  edtConnectionPort.Text := '9000';
  edtReceiverPort.Text := '9000';
  edtReceiverIP.Text := '127.0.0.1';
  chkEnableDebugLog.Checked := False;
  chkEnableSlowDisk.Checked := False;
  chkDisablePauseWhenThrottling.Checked := False;
  chkDisableHashVerify.Checked := False;
  chkChunkLargeFiles.Checked := False;
  rgParallelRun.ItemIndex := 3;

  AttachSettingsHandlers;
  LoadSettings;

  ResetSenderProgress;
  ResetReceiverProgress;
  SetSenderButtonsState(False);
  RefreshCombinedStatus;
  InitServer;
end;

procedure TForm1.FormDestroy(Sender: TObject);
begin
  SaveSettings;
  TInterlocked.Exchange(FSenderCancelFlag, 1);
  StopServer;

  if Assigned(FSenderThread) then
  begin
    FSenderThread.WaitFor;
    FreeAndNil(FSenderThread);
  end;

  FreeAndNil(FServer);
  FreeAndNil(FReceiveSessions);
  FreeAndNil(FSessionsLock);
  FreeAndNil(FLogLock);
  FreeAndNil(FStatusLock);
  FreeAndNil(FSenderThrottleLock);
  FreeAndNil(FSenderWorkerSlotsLock);
  FreeAndNil(FReceiverThrottleLock);
  FreeAndNil(FReceiverPeerLock);
end;

procedure TForm1.AttachSettingsHandlers;
begin
  edtSaveTo.OnChange := SettingChanged;
  edtConnectionPort.OnChange := SettingChanged;
  edtReadFrom.OnChange := SettingChanged;
  edtReceiverIP.OnChange := SettingChanged;
  edtReceiverPort.OnChange := SettingChanged;
  rgParallelRun.OnClick := SettingChanged;
  chkChunkLargeFiles.OnClick := SettingChanged;
  pcModes.OnChange := SettingChanged;
end;

procedure TForm1.LoadSettings;
var
  Ini: TIniFile;
  S: string;
  ParallelModeText: string;
  ParsedMode: TParallelRunMode;
  ParallelIndex: Integer;
  HasLegacyParallelIndex: Boolean;
  TabIndex: Integer;
begin
  if (FSettingsFilePath = '') or (not TFile.Exists(FSettingsFilePath)) then
    Exit;

  FLoadingSettings := True;
  try
    try
      Ini := TIniFile.Create(FSettingsFilePath);
      try
        S := Trim(Ini.ReadString('Receiver', 'SaveTo', edtSaveTo.Text));
        if S <> '' then
          edtSaveTo.Text := S;
        edtConnectionPort.Text := Trim(Ini.ReadString('Receiver', 'Port', edtConnectionPort.Text));
        chkEnableDebugLog.Checked := Ini.ReadBool('Receiver', 'EnableDebugLog', chkEnableDebugLog.Checked);
        chkEnableSlowDisk.Checked := Ini.ReadBool('Receiver', 'EnableSlowDisk', chkEnableSlowDisk.Checked);
        chkDisablePauseWhenThrottling.Checked := Ini.ReadBool('Receiver',
          'DisablePauseWhenThrottling', chkDisablePauseWhenThrottling.Checked);
        chkDisableHashVerify.Checked := Ini.ReadBool('Receiver',
          'DisableHashVerify', chkDisableHashVerify.Checked);

        edtReadFrom.Text := Trim(Ini.ReadString('Sender', 'ReadFrom', edtReadFrom.Text));
        edtReceiverIP.Text := Trim(Ini.ReadString('Sender', 'ReceiverIP', edtReceiverIP.Text));
        edtReceiverPort.Text := Trim(Ini.ReadString('Sender', 'ReceiverPort', edtReceiverPort.Text));
        chkChunkLargeFiles.Checked := Ini.ReadBool('Sender', 'ChunkLargeFiles', chkChunkLargeFiles.Checked);

        ParallelModeText := Trim(Ini.ReadString('Sender', 'ParallelRunMode', ''));
        if (ParallelModeText <> '') and TryParseWireParallelMode(ParallelModeText, ParsedMode) then
        begin
          case ParsedMode of
            prNone: rgParallelRun.ItemIndex := 0;
            prMinimal: rgParallelRun.ItemIndex := 1;
            prSoft: rgParallelRun.ItemIndex := 2;
            prMedium: rgParallelRun.ItemIndex := 3;
            prMoreParallel: rgParallelRun.ItemIndex := 4;
            prHyperParallel: rgParallelRun.ItemIndex := 5;
          end;
        end
        else
        begin
          // Backward compatibility for old settings.ini without "None".
          HasLegacyParallelIndex := Ini.ValueExists('Sender', 'ParallelRunIndex');
          if HasLegacyParallelIndex then
          begin
            ParallelIndex := Ini.ReadInteger('Sender', 'ParallelRunIndex', rgParallelRun.ItemIndex);
            if (ParallelIndex >= 0) and (ParallelIndex <= 4) then
              Inc(ParallelIndex);
            if (ParallelIndex >= 0) and (ParallelIndex < rgParallelRun.Items.Count) then
              rgParallelRun.ItemIndex := ParallelIndex;
          end;
        end;

        TabIndex := Ini.ReadInteger('UI', 'TabIndex', pcModes.TabIndex);
        if (TabIndex >= 0) and (TabIndex < pcModes.PageCount) then
          pcModes.TabIndex := TabIndex;
      finally
        Ini.Free;
      end;
    except
      on E: Exception do
        LogError('Settings load error: ' + E.Message);
    end;
  finally
    FLoadingSettings := False;
  end;

  if chkEnableDebugLog.Checked then
    TInterlocked.Exchange(FDebugLogFlag, 1)
  else
    TInterlocked.Exchange(FDebugLogFlag, 0);

  if chkEnableSlowDisk.Checked then
    TInterlocked.Exchange(FReceiverSlowDiskFlag, 1)
  else
    TInterlocked.Exchange(FReceiverSlowDiskFlag, 0);

  if chkDisablePauseWhenThrottling.Checked then
    TInterlocked.Exchange(FReceiverDisablePauseFlag, 1)
  else
    TInterlocked.Exchange(FReceiverDisablePauseFlag, 0);

  if chkDisableHashVerify.Checked then
    TInterlocked.Exchange(FReceiverDisableHashVerifyFlag, 1)
  else
    TInterlocked.Exchange(FReceiverDisableHashVerifyFlag, 0);
end;

procedure TForm1.SaveSettings;
var
  Ini: TIniFile;
begin
  if FLoadingSettings then
    Exit;
  if FSettingsFilePath = '' then
    Exit;

  try
    Ini := TIniFile.Create(FSettingsFilePath);
    try
      Ini.WriteString('Receiver', 'SaveTo', Trim(edtSaveTo.Text));
      Ini.WriteString('Receiver', 'Port', Trim(edtConnectionPort.Text));
      Ini.WriteBool('Receiver', 'EnableDebugLog', chkEnableDebugLog.Checked);
      Ini.WriteBool('Receiver', 'EnableSlowDisk', chkEnableSlowDisk.Checked);
      Ini.WriteBool('Receiver', 'DisablePauseWhenThrottling',
        chkDisablePauseWhenThrottling.Checked);
      Ini.WriteBool('Receiver', 'DisableHashVerify', chkDisableHashVerify.Checked);

      Ini.WriteString('Sender', 'ReadFrom', Trim(edtReadFrom.Text));
      Ini.WriteString('Sender', 'ReceiverIP', Trim(edtReceiverIP.Text));
      Ini.WriteString('Sender', 'ReceiverPort', Trim(edtReceiverPort.Text));
      Ini.WriteBool('Sender', 'ChunkLargeFiles', chkChunkLargeFiles.Checked);
      Ini.WriteInteger('Sender', 'ParallelRunIndex', rgParallelRun.ItemIndex);
      Ini.WriteString('Sender', 'ParallelRunMode',
        ParallelRunModeToWire(GetSelectedParallelRunMode));

      Ini.WriteInteger('UI', 'TabIndex', pcModes.TabIndex);
      Ini.UpdateFile;
    finally
      Ini.Free;
    end;
  except
    on E: Exception do
      LogError('Settings save error: ' + E.Message);
  end;
end;

procedure TForm1.SettingChanged(Sender: TObject);
begin
  SaveSettings;
end;

function TForm1.ParallelRunModeToWire(const Mode: TParallelRunMode): string;
begin
  case Mode of
    prNone: Result := 'NONE';
    prMinimal: Result := 'MINIMAL';
    prSoft: Result := 'SOFT';
    prMedium: Result := 'MEDIUM';
    prMoreParallel: Result := 'MORE_PARALLEL';
    prHyperParallel: Result := 'HYPER_PARALLEL';
  else
    Result := 'MEDIUM';
  end;
end;

function TForm1.ParallelRunModeToCaption(const Mode: TParallelRunMode): string;
begin
  case Mode of
    prNone: Result := 'None';
    prMinimal: Result := 'Minimal';
    prSoft: Result := 'Soft';
    prMedium: Result := 'Medium';
    prMoreParallel: Result := 'More Parallel';
    prHyperParallel: Result := 'Hyper Parallel';
  else
    Result := 'Medium';
  end;
end;

function TForm1.TryParseWireParallelMode(const S: string; out Mode: TParallelRunMode): Boolean;
var
  V: string;
begin
  V := UpperCase(Trim(S));
  Result := True;
  if V = 'NONE' then
    Mode := prNone
  else if V = 'MINIMAL' then
    Mode := prMinimal
  else if V = 'SOFT' then
    Mode := prSoft
  else if V = 'MEDIUM' then
    Mode := prMedium
  else if (V = 'MORE_PARALLEL') or (V = 'MOREPARALLEL') then
    Mode := prMoreParallel
  else if (V = 'HYPER_PARALLEL') or (V = 'HYPERPARALLEL') then
    Mode := prHyperParallel
  else
    Result := False;
end;

function TForm1.GetEffectiveParallelMode: TParallelRunMode;
begin
  FSenderThrottleLock.Acquire;
  try
    if Ord(FSenderAdaptiveLimitMode) < Ord(FSenderParallelMode) then
      Result := FSenderAdaptiveLimitMode
    else
      Result := FSenderParallelMode;
  finally
    FSenderThrottleLock.Release;
  end;
end;

function TForm1.BuildThrottleStatusCaption(const ReceiverLimit, UserMode: TParallelRunMode;
  const ReasonValue: string; const IsReset: Boolean): string;
var
  EffectiveMode: TParallelRunMode;
  ReasonText: string;
begin
  if Ord(ReceiverLimit) < Ord(UserMode) then
    EffectiveMode := ReceiverLimit
  else
    EffectiveMode := UserMode;

  if IsReset then
    Exit(Format('Throttle Finished. Now Parallel Run in %s mode.',
      [ParallelRunModeToCaption(EffectiveMode)]));

  if ReasonValue = 'DISK+NETWORK' then
    ReasonText := 'network and disk'
  else if ReasonValue = 'DISK' then
    ReasonText := 'disk'
  else if ReasonValue = 'NETWORK' then
    ReasonText := 'network'
  else
    ReasonText := 'receiver load';

  Result := Format('Throttle Status: throttling by %s. Parallel Run reduced to %s mode.',
    [ReasonText, ParallelRunModeToCaption(EffectiveMode)]);
end;

procedure TForm1.UpdateThrottleStatusCaption(const CaptionText: string);
begin
  lblThrottleStatus.Caption := CaptionText;
end;

procedure TForm1.SchedulePauseStatusRefresh(const RequestedPauseUntil: UInt64);
begin
  TThread.CreateAnonymousThread(
    procedure
    var
      NowTick: UInt64;
      PauseUntil: UInt64;
      LimitNow: TParallelRunMode;
      UserModeNow: TParallelRunMode;
      ReasonNow: string;
      LocalStatusText: string;
      IsResetNow: Boolean;
    begin
      while True do
      begin
        if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
          Exit;

        NowTick := GetTickCount64;
        FSenderThrottleLock.Acquire;
        try
          PauseUntil := FSenderPauseUntilTick;
          if PauseUntil <> RequestedPauseUntil then
            Exit;

          if (PauseUntil > 0) and (NowTick < PauseUntil) then
          begin
            // Keep waiting until pause window is over.
          end
          else
          begin
            if FSenderPauseUntilTick > 0 then
              FSenderPauseUntilTick := 0;

            LimitNow := FSenderAdaptiveLimitMode;
            UserModeNow := FSenderParallelMode;
            ReasonNow := FSenderAdaptiveReason;
            IsResetNow := (LimitNow = prHyperParallel) and SameText(ReasonNow, 'NONE');
            LocalStatusText := BuildThrottleStatusCaption(LimitNow, UserModeNow, ReasonNow,
              IsResetNow);

            TThread.Queue(nil,
              procedure
              begin
                UpdateThrottleStatusCaption(LocalStatusText);
              end);
            Exit;
          end;
        finally
          FSenderThrottleLock.Release;
        end;

        Sleep(120);
      end;
    end).Start;
end;

procedure TForm1.ResetSenderAdaptiveParallel;
begin
  FSenderThrottleLock.Acquire;
  try
    FSenderAdaptiveLimitMode := prHyperParallel;
    FSenderAdaptiveReason := 'NONE';
    FSenderLastThrottleDownTick := 0;
    FSenderPauseUntilTick := 0;
    FSenderPauseCooldownUntilTick := 0;
  finally
    FSenderThrottleLock.Release;
  end;
end;

procedure TForm1.ApplyReceiverParallelHintFromAck(const AckLine: string);
var
  AckObj: TJSONObject;
  HintValue: string;
  ReasonValue: string;
  NewLimit: TParallelRunMode;
  OldLimit: TParallelRunMode;
  OldReason: string;
  StatusText: string;
  IsResetHint: Boolean;
  NowTick: UInt64;
  RemainingMs: Int64;
  RequestedLimit: TParallelRunMode;
  PauseMs: Integer;
  PauseApplied: Boolean;
  PauseUntilTick: UInt64;
  StatusNeedsUpdate: Boolean;
  WasPauseActive: Boolean;
  IsPauseActive: Boolean;
  PauseLeftSec: Integer;
begin
  AckObj := TJSONObject(TJSONObject.ParseJSONValue(AckLine));
  try
    if not Assigned(AckObj) then
      Exit;

    HintValue := UpperCase(JsonGetString(AckObj, 'parallelHint', ''));
    if HintValue = '' then
      Exit;
    ReasonValue := UpperCase(JsonGetString(AckObj, 'throttleReason', 'NONE'));
    IsResetHint := HintValue = 'RESET';

    if IsResetHint then
      NewLimit := prHyperParallel
    else if not TryParseWireParallelMode(HintValue, NewLimit) then
      Exit;
    RequestedLimit := NewLimit;
    PauseMs := JsonGetInt(AckObj, 'pauseMs', 0);
    if PauseMs < 0 then
      PauseMs := 0;

    NowTick := GetTickCount64;
    RemainingMs := 0;
    PauseApplied := False;
    FSenderThrottleLock.Acquire;
    try
      OldLimit := FSenderAdaptiveLimitMode;
      OldReason := FSenderAdaptiveReason;
      WasPauseActive := FSenderPauseUntilTick > NowTick;

      if (FSenderPauseUntilTick > 0) and (NowTick >= FSenderPauseUntilTick) then
        FSenderPauseUntilTick := 0;

      if Ord(NewLimit) < Ord(OldLimit) then
      begin
        // Downgrade is immediate.
        FSenderAdaptiveLimitMode := NewLimit;
        FSenderAdaptiveReason := ReasonValue;
        FSenderLastThrottleDownTick := NowTick;
      end
      else if Ord(NewLimit) > Ord(OldLimit) then
      begin
        // Upgrade/reset is allowed only after cooldown from last downgrade.
        if (FSenderLastThrottleDownTick = 0) or
          ((NowTick - FSenderLastThrottleDownTick) >= THROTTLE_UPSHIFT_DELAY_MS) then
        begin
          FSenderAdaptiveLimitMode := NewLimit;
          FSenderAdaptiveReason := ReasonValue;
        end
        else
        begin
          RemainingMs := Int64(THROTTLE_UPSHIFT_DELAY_MS) -
            Int64(NowTick - FSenderLastThrottleDownTick);
          if RemainingMs < 0 then
            RemainingMs := 0;
          // Keep previous mode/reason until cooldown expires.
          NewLimit := OldLimit;
          ReasonValue := OldReason;
          IsResetHint := False;
        end;
      end
      else
      begin
        // Same mode, allow reason update.
        FSenderAdaptiveReason := ReasonValue;
      end;

      NewLimit := FSenderAdaptiveLimitMode;
      ReasonValue := FSenderAdaptiveReason;

      // Emergency pause: applied only with cooldown to avoid flapping.
      if PauseMs > 0 then
      begin
        if (NowTick >= FSenderPauseCooldownUntilTick) or
          (NowTick >= FSenderPauseUntilTick) then
        begin
          PauseUntilTick := NowTick + UInt64(PauseMs);
          if PauseUntilTick > FSenderPauseUntilTick then
            FSenderPauseUntilTick := PauseUntilTick;
          FSenderPauseCooldownUntilTick := NowTick + SENDER_PAUSE_COOLDOWN_MS;
          PauseApplied := True;
        end;
      end;

      IsPauseActive := FSenderPauseUntilTick > NowTick;
      PauseUntilTick := FSenderPauseUntilTick;
    finally
      FSenderThrottleLock.Release;
    end;

    if RemainingMs > 0 then
      DebugLog(Format('Sender adaptive upshift delayed for %d ms (requested=%s, current=%s).',
        [RemainingMs, ParallelRunModeToWire(RequestedLimit), ParallelRunModeToWire(OldLimit)]));

    StatusNeedsUpdate := (OldLimit <> NewLimit) or (not SameText(OldReason, ReasonValue)) or
      PauseApplied or (WasPauseActive <> IsPauseActive);

    if PauseMs > 0 then
    begin
      if PauseApplied then
        DebugLog(Format('Sender emergency pause requested: %d ms. pauseUntil=%d',
          [PauseMs, PauseUntilTick]))
      else
        DebugLog(Format('Sender emergency pause ignored due cooldown. requested=%d ms',
          [PauseMs]));
    end;

    if StatusNeedsUpdate then
    begin
      DebugLog(Format('Sender adaptive state: limit=%s reason=%s',
        [ParallelRunModeToWire(NewLimit), ReasonValue]));
      StatusText := BuildThrottleStatusCaption(NewLimit, FSenderParallelMode, ReasonValue, IsResetHint);
      if IsPauseActive and (PauseUntilTick > NowTick) then
      begin
        PauseLeftSec := Integer((PauseUntilTick - NowTick + 999) div 1000);
        if PauseLeftSec < 1 then
          PauseLeftSec := 1;
        StatusText := StatusText + Format(' Emergency pause active (%d sec left).', [PauseLeftSec]);
      end;
      TThread.Queue(nil,
        procedure
        begin
          UpdateThrottleStatusCaption(StatusText);
        end);

      if PauseApplied and (PauseUntilTick > NowTick) then
        SchedulePauseStatusRefresh(PauseUntilTick);
    end;
  finally
    AckObj.Free;
  end;
end;

function TForm1.AcquireSenderWorkerSlot(const TotalFileCount: Integer): Boolean;
var
  AllowedWorkers: Integer;
begin
  while True do
  begin
    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
      Exit(False);
    if not WaitForSenderPauseIfNeeded then
      Exit(False);

    AllowedWorkers := DetermineThreadCount(TotalFileCount, GetEffectiveParallelMode);
    if AllowedWorkers < 1 then
      AllowedWorkers := 1;

    FSenderWorkerSlotsLock.Acquire;
    try
      if FSenderActiveWorkers < AllowedWorkers then
      begin
        Inc(FSenderActiveWorkers);
        Exit(True);
      end;
    finally
      FSenderWorkerSlotsLock.Release;
    end;

    Sleep(60);
  end;
end;

procedure TForm1.ReleaseSenderWorkerSlot;
begin
  FSenderWorkerSlotsLock.Acquire;
  try
    if FSenderActiveWorkers > 0 then
      Dec(FSenderActiveWorkers);
  finally
    FSenderWorkerSlotsLock.Release;
  end;
end;

function TForm1.WaitForSenderPauseIfNeeded: Boolean;
var
  NowTick: UInt64;
  PauseUntil: UInt64;
  NeedStatusRefresh: Boolean;
  CurrentLimit: TParallelRunMode;
  CurrentReason: string;
  CurrentUserMode: TParallelRunMode;
  StatusText: string;
begin
  CurrentLimit := prHyperParallel;
  CurrentReason := 'NONE';
  CurrentUserMode := prMedium;
  while True do
  begin
    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
      Exit(False);

    NeedStatusRefresh := False;
    FSenderThrottleLock.Acquire;
    try
      NowTick := GetTickCount64;
      if (FSenderPauseUntilTick > 0) and (NowTick >= FSenderPauseUntilTick) then
      begin
        FSenderPauseUntilTick := 0;
        NeedStatusRefresh := True;
        CurrentLimit := FSenderAdaptiveLimitMode;
        CurrentReason := FSenderAdaptiveReason;
        CurrentUserMode := FSenderParallelMode;
      end;
      PauseUntil := FSenderPauseUntilTick;
    finally
      FSenderThrottleLock.Release;
    end;

    if NeedStatusRefresh then
    begin
      StatusText := BuildThrottleStatusCaption(CurrentLimit, CurrentUserMode, CurrentReason,
        (CurrentLimit = prHyperParallel) and SameText(CurrentReason, 'NONE'));
      TThread.Queue(nil,
        procedure
        begin
          UpdateThrottleStatusCaption(StatusText);
        end);
    end;

    NowTick := GetTickCount64;
    if (PauseUntil = 0) or (NowTick >= PauseUntil) then
      Exit(True);

    Sleep(120);
  end;
end;

function TForm1.ScoreToReceiverLimit(const Score: Integer): TParallelRunMode;
begin
  if Score >= 11 then
    Result := prNone
  else if Score >= 9 then
    Result := prMinimal
  else if Score >= 7 then
    Result := prSoft
  else if Score >= 4 then
    Result := prMedium
  else if Score >= 2 then
    Result := prMoreParallel
  else
    Result := prHyperParallel;
end;

procedure TForm1.UpdateReceiverPerformanceSample(const IsDiskSample: Boolean; const Bytes,
  DurationMs: Int64);
const
  MIN_SAMPLE_BYTES: Int64 = 1 * 1024 * 1024;
  DISK_SLOW_BITS_PER_SEC: Int64 = 25 * 1024 * 1024 * 8;
  DISK_SLOW_MODE_BITS_PER_SEC: Int64 = 12 * 1024 * 1024 * 8;
var
  BitsPerSec: Int64;
  Slow: Boolean;
  VeryFast: Boolean;
  SlowDiskMode: Boolean;
  PrevLimit: TParallelRunMode;
  NewLimit: TParallelRunMode;
  DiskScore: Integer;
  NetworkScore: Integer;
  HighestScore: Integer;
  EffectiveScore: Integer;
begin
  if DurationMs <= 0 then
    Exit;

  if IsDiskSample then
  begin
    FReceiverThrottleLock.Acquire;
    try
      FReceiverLastDiskDurationMs := DurationMs;
    finally
      FReceiverThrottleLock.Release;
    end;
  end;

  if Bytes < MIN_SAMPLE_BYTES then
    Exit;

  SlowDiskMode := TInterlocked.CompareExchange(FReceiverSlowDiskFlag, 0, 0) = 1;
  BitsPerSec := (Bytes * 8 * 1000) div DurationMs;
  if IsDiskSample then
  begin
    if SlowDiskMode then
    begin
      Slow := BitsPerSec < DISK_SLOW_MODE_BITS_PER_SEC;
      VeryFast := BitsPerSec > (DISK_SLOW_MODE_BITS_PER_SEC * 2);
    end
    else
    begin
      Slow := BitsPerSec < DISK_SLOW_BITS_PER_SEC;
      VeryFast := BitsPerSec > (DISK_SLOW_BITS_PER_SEC * 2);
    end;
  end
  else
  begin
    if SlowDiskMode then
    begin
      Slow := BitsPerSec < ((STREAM_SPEED_BITS_PER_SEC * 7) div 10);
      VeryFast := BitsPerSec > ((STREAM_SPEED_BITS_PER_SEC * 14) div 10);
    end
    else
    begin
      Slow := BitsPerSec < ((STREAM_SPEED_BITS_PER_SEC * 8) div 10);
      VeryFast := BitsPerSec > ((STREAM_SPEED_BITS_PER_SEC * 12) div 10);
    end;
  end;

  FReceiverThrottleLock.Acquire;
  try
    PrevLimit := FReceiverParallelLimit;
    if IsDiskSample then
    begin
      if Slow then
      begin
        if SlowDiskMode then
          Inc(FReceiverDiskScore, 1)
        else
          Inc(FReceiverDiskScore, 2);
      end
      else if VeryFast then
        Dec(FReceiverDiskScore, 2)
      else
        Dec(FReceiverDiskScore, 1);

      if FReceiverDiskScore < 0 then
        FReceiverDiskScore := 0
      else if FReceiverDiskScore > 12 then
        FReceiverDiskScore := 12;
    end
    else
    begin
      if Slow then
      begin
        if SlowDiskMode then
          Inc(FReceiverNetworkScore, 1)
        else
          Inc(FReceiverNetworkScore, 2);
      end
      else if VeryFast then
        Dec(FReceiverNetworkScore, 2)
      else
        Dec(FReceiverNetworkScore, 1);

      if FReceiverNetworkScore < 0 then
        FReceiverNetworkScore := 0
      else if FReceiverNetworkScore > 12 then
        FReceiverNetworkScore := 12;
    end;

    if FReceiverDiskScore > FReceiverNetworkScore then
      HighestScore := FReceiverDiskScore
    else
      HighestScore := FReceiverNetworkScore;

    EffectiveScore := HighestScore;
    if SlowDiskMode then
    begin
      Dec(EffectiveScore, 2);
      if EffectiveScore < 0 then
        EffectiveScore := 0;
    end;

    FReceiverParallelLimit := ScoreToReceiverLimit(EffectiveScore);
    NewLimit := FReceiverParallelLimit;
    DiskScore := FReceiverDiskScore;
    NetworkScore := FReceiverNetworkScore;
  finally
    FReceiverThrottleLock.Release;
  end;

  if PrevLimit <> NewLimit then
    DebugLog(Format('Receiver throttle limit changed to %s (diskScore=%d netScore=%d)',
      [ParallelRunModeToWire(NewLimit), DiskScore, NetworkScore]));
end;

procedure TForm1.GetReceiverParallelHint(out ParallelHint, ThrottleReason: string;
  out PauseMs: Integer);
var
  DiskScore: Integer;
  NetworkScore: Integer;
  LimitMode: TParallelRunMode;
  HighestScore: Integer;
  LastDiskDurationMs: Int64;
  SlowDiskMode: Boolean;
  DisablePauseMode: Boolean;
  ActiveExec: Integer;
  ContextList: TList;
begin
  FReceiverThrottleLock.Acquire;
  try
    DiskScore := FReceiverDiskScore;
    NetworkScore := FReceiverNetworkScore;
    LimitMode := FReceiverParallelLimit;
    LastDiskDurationMs := FReceiverLastDiskDurationMs;
    SlowDiskMode := FReceiverSlowDiskFlag = 1;
  finally
    FReceiverThrottleLock.Release;
  end;
  DisablePauseMode := TInterlocked.CompareExchange(FReceiverDisablePauseFlag, 0, 0) = 1;

  if (DiskScore <= 1) and (NetworkScore <= 1) and (LimitMode = prHyperParallel) then
    ParallelHint := 'RESET'
  else
    ParallelHint := ParallelRunModeToWire(LimitMode);

  if (DiskScore >= 4) and (NetworkScore >= 4) then
    ThrottleReason := 'DISK+NETWORK'
  else if DiskScore >= 4 then
    ThrottleReason := 'DISK'
  else if NetworkScore >= 4 then
    ThrottleReason := 'NETWORK'
  else
    ThrottleReason := 'NONE';

  if DiskScore > NetworkScore then
    HighestScore := DiskScore
  else
    HighestScore := NetworkScore;

  PauseMs := 0;

  // Connection-pressure brake is based on active execute threads.
  ActiveExec := TInterlocked.CompareExchange(FReceiverExecuteActive, 0, 0);
  if Assigned(FServer) and FServer.Active then
  begin
    ContextList := FServer.Contexts.LockList;
    try
      if ContextList.Count > ActiveExec then
        ActiveExec := ContextList.Count;
    finally
      FServer.Contexts.UnlockList;
    end;
  end;

  // User explicitly disabled all sender pauses on throttling.
  if DisablePauseMode then
    Exit;

  // Emergency pause is only allowed after receiver goes beyond the hard thread threshold.
  if ActiveExec <= RECEIVER_PAUSE_CONNECTION_THRESHOLD then
    Exit;

  if SlowDiskMode then
  begin
    // In slow-disk mode pause is sent only when disk response exceeds 1500 ms.
    if LastDiskDurationMs >= 1500 then
      PauseMs := RECEIVER_EMERGENCY_PAUSE_MS;
  end
  else
  begin
    // Emergency brake: when receiver is still overloaded even at NONE limit.
    if (LimitMode = prNone) and (HighestScore >= RECEIVER_EMERGENCY_SCORE) then
      PauseMs := RECEIVER_EMERGENCY_PAUSE_MS;

    if PauseMs < RECEIVER_CONNECTION_PRESSURE_PAUSE_MS then
      PauseMs := RECEIVER_CONNECTION_PRESSURE_PAUSE_MS;
  end;
end;

procedure TForm1.InitServer;
var
  Scheduler: TIdSchedulerOfThreadPool;
begin
  FServer := TIdTCPServer.Create(Self);
  FServer.MaxConnections := RECEIVER_MAX_CONNECTIONS;
  FServer.ListenQueue := RECEIVER_LISTEN_QUEUE;
  Scheduler := TIdSchedulerOfThreadPool.Create(FServer);
  Scheduler.PoolSize := RECEIVER_WORKER_POOL_SIZE;
  Scheduler.MaxThreads := RECEIVER_WORKER_MAX_THREADS;
  FServer.Scheduler := Scheduler;
  FServer.OnExecute := ServerExecute;
  DebugLog(Format('Receiver scheduler configured. maxConnections=%d listenQueue=%d pool=%d maxThreads=%d',
    [RECEIVER_MAX_CONNECTIONS, RECEIVER_LISTEN_QUEUE, RECEIVER_WORKER_POOL_SIZE,
    RECEIVER_WORKER_MAX_THREADS]));
end;

procedure TForm1.StartServer;
var
  Port: Integer;
  SavePath: string;
begin
  DebugLog('StartServer requested.');
  SavePath := Trim(edtSaveTo.Text);
  if SavePath = '' then
    raise Exception.Create('Save to folder is required.');
  if not TryParsePort(edtConnectionPort.Text, Port) then
    raise Exception.Create('Invalid connection port.');

  System.SysUtils.ForceDirectories(SavePath);
  if not TDirectory.Exists(SavePath) then
    raise Exception.Create('Unable to create receiver folder.');

  FReceiverSavePath := SavePath;
  FServer.DefaultPort := Port;
  FServer.Active := True;
  FReceiverThrottleLock.Acquire;
  try
    FReceiverDiskScore := 0;
    FReceiverNetworkScore := 0;
    FReceiverParallelLimit := prHyperParallel;
    FReceiverLastDiskDurationMs := 0;
  finally
    FReceiverThrottleLock.Release;
  end;
  if chkEnableSlowDisk.Checked then
    TInterlocked.Exchange(FReceiverSlowDiskFlag, 1)
  else
    TInterlocked.Exchange(FReceiverSlowDiskFlag, 0);
  if chkDisablePauseWhenThrottling.Checked then
    TInterlocked.Exchange(FReceiverDisablePauseFlag, 1)
  else
    TInterlocked.Exchange(FReceiverDisablePauseFlag, 0);
  if chkDisableHashVerify.Checked then
    TInterlocked.Exchange(FReceiverDisableHashVerifyFlag, 1)
  else
    TInterlocked.Exchange(FReceiverDisableHashVerifyFlag, 0);
  SetActiveSenderPeerIP('');
  TInterlocked.Exchange(FReceiverRestartPending, 0);
  TInterlocked.Exchange(FReceiverExecuteActive, 0);
  TInterlocked.Exchange(FReceiverExecutePeak, 0);
  FReceiverRunning := True;
  btnToggleReceive.Caption := 'Stop Receive';
  RefreshCombinedStatus;
  DebugLog(Format('Receiver started. SaveTo=%s, Port=%d', [SavePath, Port]));
end;

procedure TForm1.StopServer;
begin
  DebugLog('StopServer requested.');
  TInterlocked.Exchange(FReceiverRestartPending, 0);
  if Assigned(FServer) and FServer.Active then
    FServer.Active := False;
  FReceiverRunning := False;
  SetActiveSenderPeerIP('');
  btnToggleReceive.Caption := 'Start Receive';
  SetReceivingFile('');
  RefreshCombinedStatus;
  DebugLog(Format('Receiver execute peak=%d', [TInterlocked.CompareExchange(FReceiverExecutePeak, 0, 0)]));
  DebugLog('Receiver stopped.');
end;

procedure TForm1.btnToggleReceiveClick(Sender: TObject);
begin
  try
    if FReceiverRunning then
      StopServer
    else
      StartServer;
  except
    on E: Exception do
    begin
      LogError('Receiver start/stop error: ' + E.Message);
      ShowMessage('Receiver error: ' + E.Message);
    end;
  end;
end;

procedure TForm1.btnBrowseSaveToClick(Sender: TObject);
var
  Directory: string;
begin
  Directory := edtSaveTo.Text;
  if SelectDirectory('Select receiver folder', '', Directory) then
    edtSaveTo.Text := Directory;
end;

procedure TForm1.btnBrowseReadFromClick(Sender: TObject);
var
  Directory: string;
begin
  Directory := edtReadFrom.Text;
  if SelectDirectory('Select sender folder', '', Directory) then
    edtReadFrom.Text := Directory;
end;

procedure TForm1.btnStartTransferClick(Sender: TObject);
var
  SourceDir: string;
  Host: string;
  Port: Integer;
  ParallelMode: TParallelRunMode;
begin
  if FSenderWorking then
    Exit;

  SourceDir := Trim(edtReadFrom.Text);
  Host := Trim(edtReceiverIP.Text);
  if (SourceDir = '') or (not TDirectory.Exists(SourceDir)) then
  begin
    ShowMessage('Read from folder is invalid.');
    Exit;
  end;
  if Host = '' then
  begin
    ShowMessage('Receiver IP is required.');
    Exit;
  end;
  if not TryParsePort(edtReceiverPort.Text, Port) then
  begin
    ShowMessage('Receiver port is invalid.');
    Exit;
  end;
  ParallelMode := GetSelectedParallelRunMode;

  if Assigned(FSenderThread) then
  begin
    FSenderThread.WaitFor;
    FreeAndNil(FSenderThread);
  end;

  FSenderWorking := True;
  FSenderFinalMessage := '';
  FSenderChunkLargeFiles := chkChunkLargeFiles.Checked;
  FSenderParallelMode := ParallelMode;
  ResetSenderAdaptiveParallel;
  FSenderWorkerSlotsLock.Acquire;
  try
    FSenderActiveWorkers := 0;
  finally
    FSenderWorkerSlotsLock.Release;
  end;
  TInterlocked.Exchange(FSenderCancelFlag, 0);
  ResetSenderProgress;
  SetSenderButtonsState(True);
  SetSendingFile('');
  RefreshCombinedStatus;

  FSenderThread := TThread.CreateAnonymousThread(
    procedure
    begin
      RunSenderTransfer(SourceDir, Host, Port, ParallelMode);
    end);
  FSenderThread.FreeOnTerminate := False;
  FSenderThread.Start;
end;

procedure TForm1.btnBreakTransferClick(Sender: TObject);
begin
  if not FSenderWorking then
    Exit;
  TInterlocked.Exchange(FSenderCancelFlag, 1);
  btnBreakTransfer.Enabled := False;
end;

procedure TForm1.chkEnableDebugLogClick(Sender: TObject);
begin
  if chkEnableDebugLog.Checked then
  begin
    TInterlocked.Exchange(FDebugLogFlag, 1);
    DebugLog('Debug log enabled.');
  end
  else
  begin
    DebugLog('Debug log disabled.');
    TInterlocked.Exchange(FDebugLogFlag, 0);
  end;
  SaveSettings;
end;

procedure TForm1.chkEnableSlowDiskClick(Sender: TObject);
begin
  if chkEnableSlowDisk.Checked then
    TInterlocked.Exchange(FReceiverSlowDiskFlag, 1)
  else
    TInterlocked.Exchange(FReceiverSlowDiskFlag, 0);
  SaveSettings;
end;

procedure TForm1.chkDisablePauseWhenThrottlingClick(Sender: TObject);
begin
  if chkDisablePauseWhenThrottling.Checked then
    TInterlocked.Exchange(FReceiverDisablePauseFlag, 1)
  else
    TInterlocked.Exchange(FReceiverDisablePauseFlag, 0);
  SaveSettings;
end;

procedure TForm1.chkDisableHashVerifyClick(Sender: TObject);
begin
  if chkDisableHashVerify.Checked then
    TInterlocked.Exchange(FReceiverDisableHashVerifyFlag, 1)
  else
    TInterlocked.Exchange(FReceiverDisableHashVerifyFlag, 0);
  SaveSettings;
end;

procedure TForm1.ServerExecute(AContext: TIdContext);
var
  IO: TIdIOHandler;
  Hello: string;
  HeaderLine: string;
  HeaderJSON: TJSONObject;
  Command: string;
  SessionId: string;
  ActiveNow: Integer;
  PeakNow: Integer;
  PeerIP: string;
  PeerText: string;
  MsgLower: string;
begin
  Hello := '';
  PeerIP := '';
  PeerText := 'unknown';
  ActiveNow := TInterlocked.Increment(FReceiverExecuteActive);
  repeat
    PeakNow := TInterlocked.CompareExchange(FReceiverExecutePeak, 0, 0);
    if ActiveNow <= PeakNow then
      Break;
    if TInterlocked.CompareExchange(FReceiverExecutePeak, ActiveNow, PeakNow) = PeakNow then
      Break;
  until False;
  try
    if (AContext = nil) or (AContext.Connection = nil) then
      Exit;

    IO := AContext.Connection.IOHandler;
    if not Assigned(IO) then
      Exit;

    PeerIP := GetPeerIP(IO);
    if PeerIP <> '' then
      PeerText := PeerIP
    else
      PeerText := 'unknown';

    if RECEIVER_PIN_ACTIVE_SENDER_IP and (not IsReceiverPeerAllowed(PeerIP)) then
    begin
      DebugLog('ServerExecute drop untrusted peer=' + PeerText);
      Exit;
    end;

    IO.DefStringEncoding := IndyTextEncoding_UTF8;
    IO.ReadTimeout := RECEIVER_HANDSHAKE_TIMEOUT_MS;
    DebugLog(Format('ServerExecute enter. active=%d peak=%d peer=%s',
      [ActiveNow, TInterlocked.CompareExchange(FReceiverExecutePeak, 0, 0), PeerText]));

    try
      try
        Hello := IO.ReadLn;
      except
        on E: EIdConnClosedGracefully do
        begin
          DebugLog('ServerExecute handshake closed by peer. peer=' + PeerText);
          Exit;
        end;
        on E: Exception do
        begin
          if SameText(E.ClassName, 'EIdReadTimeout') then
          begin
            DebugLog('ServerExecute handshake timeout drop. peer=' + PeerText);
            Exit;
          end;
          raise;
        end;
      end;

      if not SameText(Hello, 'FFT1') then
      begin
        DebugLog('ServerExecute dropped non-FFT handshake. peer=' + PeerText);
        Exit;
      end;

      IO.ReadTimeout := RECEIVER_CONTROL_TIMEOUT_MS;
      try
        HeaderLine := IO.ReadLn;
      except
        on E: EIdConnClosedGracefully do
        begin
          DebugLog('ServerExecute header closed by peer. peer=' + PeerText);
          Exit;
        end;
        on E: Exception do
        begin
          if SameText(E.ClassName, 'EIdReadTimeout') then
          begin
            DebugLog('ServerExecute header timeout drop. peer=' + PeerText);
            Exit;
          end;
          raise;
        end;
      end;

      HeaderJSON := TJSONObject(TJSONObject.ParseJSONValue(HeaderLine));
      if not Assigned(HeaderJSON) then
      begin
        DebugLog('ServerExecute dropped invalid JSON header. peer=' + PeerText);
        Exit;
      end;
      try
        Command := UpperCase(JsonGetString(HeaderJSON, 'cmd', ''));
        SessionId := JsonGetString(HeaderJSON, 'session', '');
        DebugLog(Format('Dispatch command=%s session=%s peer=%s', [Command, SessionId, PeerText]));
        if Command = 'BEGIN' then
        begin
          HandleBeginCommand(HeaderJSON, IO);
          if RECEIVER_PIN_ACTIVE_SENDER_IP and (PeerIP <> '') then
            SetActiveSenderPeerIP(PeerIP);
        end
        else if Command = 'PROBE' then
          HandleProbeCommand(IO)
        else if Command = 'BREAKPOINT' then
          HandleBreakpointCommand(HeaderJSON, IO)
        else if Command = 'FILESYNC' then
          HandleFileSyncCommand(HeaderJSON, IO)
        else if Command = 'CHUNK_BEGIN' then
          HandleChunkBeginCommand(HeaderJSON, IO)
        else if Command = 'CHUNK_PART' then
          HandleChunkPartCommand(HeaderJSON, IO)
        else if Command = 'CHUNK_FINALIZE' then
          HandleChunkFinalizeCommand(HeaderJSON, IO)
        else if Command = 'FILE' then
          HandleFileCommand(HeaderJSON, IO)
        else if Command = 'COMPLETE' then
          HandleCompleteCommand(HeaderJSON, IO)
        else
          raise Exception.Create('Unknown command: ' + Command);
      finally
        HeaderJSON.Free;
      end;
    except
      on E: EIdConnClosedGracefully do
        DebugLog('ServerExecute: peer closed connection gracefully. peer=' + PeerText);
      on E: Exception do
      begin
        MsgLower := LowerCase(E.Message);
        if SameText(E.ClassName, 'EIdReadTimeout') or
          (Pos('invalid protocol signature', MsgLower) = 1) or
          (Pos('invalid json payload', MsgLower) = 1) then
        begin
          DebugLog('ServerExecute protocol noise drop: ' + E.ClassName + ': ' + E.Message +
            ' peer=' + PeerText);
        end
        else
        begin
          DebugLog('ServerExecute exception: ' + E.ClassName + ': ' + E.Message +
            ' peer=' + PeerText);
          LogError('Receiver command error: ' + E.Message);
          if SameText(Hello, 'FFT1') then
          begin
            try
              SendAck(IO, False, E.Message);
            except
              // ignored
            end;
          end;
        end;
      end;
    end;
  finally
    try
      if Assigned(AContext) and Assigned(AContext.Connection) and AContext.Connection.Connected then
        AContext.Connection.Disconnect;
    except
      // ignored
    end;

    ActiveNow := TInterlocked.Decrement(FReceiverExecuteActive);
    if ActiveNow < 0 then
    begin
      ActiveNow := 0;
      TInterlocked.Exchange(FReceiverExecuteActive, 0);
    end;
    DebugLog(Format('ServerExecute exit. active=%d', [ActiveNow]));
  end;
end;

procedure TForm1.SendAck(const IO: TIdIOHandler; const Ok: Boolean; const MessageText: string;
  const ActionText: string);
var
  Ack: TJSONObject;
  ParallelHint: string;
  ThrottleReason: string;
  PauseMs: Integer;
begin
  GetReceiverParallelHint(ParallelHint, ThrottleReason, PauseMs);
  DebugLog(Format('ACK ok=%s action=%s msg=%s',
    [BoolToStr(Ok, True), ActionText, MessageText]));
  Ack := TJSONObject.Create;
  try
    Ack.AddPair('ok', TJSONBool.Create(Ok));
    Ack.AddPair('message', MessageText);
    if ActionText <> '' then
      Ack.AddPair('action', ActionText);
    Ack.AddPair('parallelHint', ParallelHint);
    Ack.AddPair('throttleReason', ThrottleReason);
    if PauseMs > 0 then
      Ack.AddPair('pauseMs', TJSONNumber.Create(PauseMs));
    IO.WriteLn(Ack.ToJSON);
  finally
    Ack.Free;
  end;
end;

procedure TForm1.HandleBeginCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
  RootName: string;
  BasePath: string;
  FileCount: Integer;
  TotalBytes: Int64;
  ProgressMode: TProgressMode;
  ModeName: string;
  DirsValue: TJSONValue;
  DirsArray: TJSONArray;
  DirItem: TJSONValue;
  RelPath: string;
  DirsCount: Integer;
begin
  SessionId := JsonGetString(Header, 'session', '');
  if SessionId = '' then
    raise Exception.Create('Session id is missing.');

  RootName := ExtractFileName(ProtocolToPath(JsonGetString(Header, 'root', '')));
  if RootName = '' then
    RootName := 'transfer_' + FormatDateTime('yyyymmdd_hhnnss', Now);
  DebugLog(Format('BEGIN received. session=%s root=%s', [SessionId, RootName]));

  FileCount := JsonGetInt(Header, 'fileCount', 0);
  TotalBytes := JsonGetInt64(Header, 'totalSize', 0);
  ModeName := LowerCase(JsonGetString(Header, 'progressMode', 'files'));
  if ModeName = 'bytes' then
    ProgressMode := pmBytes
  else
    ProgressMode := pmFiles;

  BasePath := TPath.Combine(FReceiverSavePath, RootName);
  System.SysUtils.ForceDirectories(BasePath);

  DirsValue := Header.Values['dirs'];
  DirsCount := 0;
  if Assigned(DirsValue) and (DirsValue is TJSONArray) then
  begin
    DirsArray := TJSONArray(DirsValue);
    DirsCount := DirsArray.Count;
    for DirItem in DirsArray do
    begin
      RelPath := ProtocolToPath(DirItem.Value);
      if RelPath = '' then
        Continue;
      if not IsSafeRelativePath(RelPath) then
        raise Exception.Create('Unsafe directory path: ' + RelPath);
      System.SysUtils.ForceDirectories(TPath.Combine(BasePath, RelPath));
    end;
  end;

  UpsertSession(SessionId, RootName, BasePath, FileCount, TotalBytes, ProgressMode);
  FActiveReceiveSessionId := SessionId;

  TThread.Queue(nil, ReceiverSessionStartedUI);

  SendAck(IO, True, 'BEGIN accepted');
  DebugLog(Format('BEGIN accepted. session=%s dirs=%d files=%d mode=%s',
    [SessionId, DirsCount, FileCount, GetProgressModeName(ProgressMode)]));
end;

procedure TForm1.HandleFileSyncCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
  RelativePath: string;
  FileSize: Int64;
  ExpectedHash: string;
  Session: TReceiveSession;
  TargetPath: string;
  ExistingSize: Int64;
  ExistingHash: string;
  HashStartMs: UInt64;
  HashDurationMs: Int64;
begin
  SessionId := JsonGetString(Header, 'session', '');
  RelativePath := ProtocolToPath(JsonGetString(Header, 'rel', ''));
  FileSize := JsonGetInt64(Header, 'size', 0);
  ExpectedHash := LowerCase(JsonGetString(Header, 'hash', ''));
  DebugLog(Format('FILESYNC received. session=%s rel=%s size=%d',
    [SessionId, RelativePath, FileSize]));

  if SessionId = '' then
    raise Exception.Create('Session id is missing in FILESYNC command.');
  if RelativePath = '' then
    raise Exception.Create('Relative file path is missing in FILESYNC command.');
  if not IsSafeRelativePath(RelativePath) then
    raise Exception.Create('Unsafe file path in FILESYNC: ' + RelativePath);
  if (ExpectedHash = '') and (not IsHashVerifyDisabled) then
    raise Exception.Create('Hash is missing in FILESYNC command.');

  Session := GetSession(SessionId);
  if not Assigned(Session) then
    raise Exception.Create('Unknown session: ' + SessionId);

  TargetPath := TPath.Combine(Session.BasePath, RelativePath);
  if not TFile.Exists(TargetPath) then
  begin
    SendAck(IO, True, 'File is missing.', 'SEND');
    DebugLog('FILESYNC action=SEND (missing)');
    Exit;
  end;

  ExistingSize := TFile.GetSize(TargetPath);
  if ExistingSize <> FileSize then
  begin
    SendAck(IO, True, 'File size differs.', 'SEND');
    DebugLog('FILESYNC action=SEND (size mismatch)');
    Exit;
  end;

  if IsHashVerifyDisabled then
  begin
    Session.AddCompletedFile(RelativePath, ExistingSize);
    QueueReceiverProgressUpdate;
    SendAck(IO, True, 'File size matches (hash verify disabled).', 'SKIP');
    DebugLog('FILESYNC action=SKIP (size match, hash verify disabled)');
    Exit;
  end;

  HashStartMs := GetTickCount64;
  ExistingHash := LowerCase(THashSHA2.GetHashStringFromFile(TargetPath));
  HashDurationMs := Int64(GetTickCount64 - HashStartMs);
  UpdateReceiverPerformanceSample(True, ExistingSize, HashDurationMs);
  if SameText(ExistingHash, ExpectedHash) then
  begin
    Session.AddCompletedFile(RelativePath, ExistingSize);
    QueueReceiverProgressUpdate;
    SendAck(IO, True, 'File is up-to-date.', 'SKIP');
    DebugLog('FILESYNC action=SKIP (hash match)');
    Exit;
  end;

  SendAck(IO, True, 'Hash differs.', 'SEND');
  DebugLog('FILESYNC action=SEND (hash mismatch)');
end;

procedure TForm1.HandleProbeCommand(const IO: TIdIOHandler);
begin
  SendAck(IO, True, 'PROBE_OK');
end;

procedure TForm1.HandleBreakpointCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
begin
  SessionId := JsonGetString(Header, 'session', '');
  if SessionId = '' then
  begin
    SendAck(IO, False, 'Session id is missing in BREAKPOINT command.');
    Exit;
  end;
  if not Assigned(GetSession(SessionId)) then
  begin
    SendAck(IO, False, 'Unknown session: ' + SessionId);
    Exit;
  end;

  SendAck(IO, True, 'BREAKPOINT accepted', 'RESTART');
  QueueReceiverServerRestart;
end;

procedure TForm1.HandleChunkBeginCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
  RelativePath: string;
  FileSize: Int64;
  ExpectedHash: string;
  ChunkCount: Integer;
  ChunkSize: Int64;
  Session: TReceiveSession;
  TargetPath: string;
  ChunkState: TChunkFileState;
begin
  SessionId := JsonGetString(Header, 'session', '');
  RelativePath := ProtocolToPath(JsonGetString(Header, 'rel', ''));
  FileSize := JsonGetInt64(Header, 'size', 0);
  ExpectedHash := LowerCase(JsonGetString(Header, 'hash', ''));
  DebugLog(Format('CHUNK_BEGIN received. session=%s rel=%s size=%d',
    [SessionId, RelativePath, FileSize]));
  ChunkCount := JsonGetInt(Header, 'chunkCount', 0);
  ChunkSize := JsonGetInt64(Header, 'chunkSize', 0);

  if SessionId = '' then
    raise Exception.Create('Session id is missing in CHUNK_BEGIN.');
  if RelativePath = '' then
    raise Exception.Create('Relative file path is missing in CHUNK_BEGIN.');
  if not IsSafeRelativePath(RelativePath) then
    raise Exception.Create('Unsafe file path in CHUNK_BEGIN: ' + RelativePath);
  if FileSize <= 0 then
    raise Exception.Create('Invalid file size in CHUNK_BEGIN.');
  if (ExpectedHash = '') and (not IsHashVerifyDisabled) then
    raise Exception.Create('Hash is missing in CHUNK_BEGIN.');
  if ChunkCount <= 0 then
    raise Exception.Create('Invalid chunk count in CHUNK_BEGIN.');
  if ChunkSize <= 0 then
    raise Exception.Create('Invalid chunk size in CHUNK_BEGIN.');
  if ChunkCount <> Integer((FileSize + ChunkSize - 1) div ChunkSize) then
    raise Exception.Create('Chunk metadata is inconsistent.');

  Session := GetSession(SessionId);
  if not Assigned(Session) then
    raise Exception.Create('Unknown session: ' + SessionId);

  TargetPath := TPath.Combine(Session.BasePath, RelativePath);
  System.SysUtils.ForceDirectories(ExtractFileDir(TargetPath));

  ChunkState := Session.BeginChunkFile(RelativePath, TargetPath, FileSize, ExpectedHash,
    ChunkCount, ChunkSize);
  if (ChunkState = nil) or (ChunkState.PartsPath = '') then
    raise Exception.Create('Unable to initialize chunk state.');

  System.SysUtils.ForceDirectories(ChunkState.PartsPath);
  SendAck(IO, True, 'CHUNK_BEGIN accepted');
  DebugLog(Format('CHUNK_BEGIN accepted. rel=%s parts=%s',
    [RelativePath, ChunkState.PartsPath]));
end;

procedure TForm1.HandleChunkPartCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
  RelativePath: string;
  ChunkIndex: Integer;
  ChunkSize: Int64;
  ExpectedChunkHash: string;
  Session: TReceiveSession;
  ChunkState: TChunkFileState;
  PartPath: string;
  TempPath: string;
  PartStream: TFileStream;
  ActualHash: string;
  ErrorText: string;
  ReadStartMs: UInt64;
  ReadDurationMs: Int64;
  HashStartMs: UInt64;
  HashDurationMs: Int64;
begin
  SessionId := JsonGetString(Header, 'session', '');
  RelativePath := ProtocolToPath(JsonGetString(Header, 'rel', ''));
  ChunkIndex := JsonGetInt(Header, 'chunkIndex', -1);
  ChunkSize := JsonGetInt64(Header, 'chunkSize', 0);
  ExpectedChunkHash := LowerCase(JsonGetString(Header, 'chunkHash', ''));
  DebugLog(Format('CHUNK_PART received. session=%s rel=%s idx=%d size=%d',
    [SessionId, RelativePath, ChunkIndex, ChunkSize]));

  if SessionId = '' then
    raise Exception.Create('Session id is missing in CHUNK_PART.');
  if RelativePath = '' then
    raise Exception.Create('Relative file path is missing in CHUNK_PART.');
  if not IsSafeRelativePath(RelativePath) then
    raise Exception.Create('Unsafe file path in CHUNK_PART: ' + RelativePath);
  if ChunkIndex < 0 then
    raise Exception.Create('Invalid chunk index in CHUNK_PART.');
  if ChunkSize <= 0 then
    raise Exception.Create('Invalid chunk size in CHUNK_PART.');
  if (ExpectedChunkHash = '') and (not IsHashVerifyDisabled) then
    raise Exception.Create('Chunk hash is missing in CHUNK_PART.');

  Session := GetSession(SessionId);
  if not Assigned(Session) then
    raise Exception.Create('Unknown session: ' + SessionId);

  ChunkState := Session.GetChunkFile(RelativePath);
  if not Assigned(ChunkState) then
    raise Exception.Create('Chunk state is missing. Send CHUNK_BEGIN first.');
  if ChunkIndex >= ChunkState.ChunkCount then
    raise Exception.Create('Chunk index is out of range.');
  if (ChunkIndex < ChunkState.ChunkCount - 1) and (ChunkSize <> ChunkState.ChunkSize) then
    raise Exception.Create('Unexpected chunk size for non-final chunk.');
  if (ChunkIndex = ChunkState.ChunkCount - 1) and (ChunkSize > ChunkState.ChunkSize) then
    raise Exception.Create('Unexpected chunk size for final chunk.');

  SetReceivingFile(RelativePath);
  PartPath := TPath.Combine(ChunkState.PartsPath, Format('part_%8.8d.bin', [ChunkIndex]));
  TempPath := PartPath + '.tmp_' + IntToHex(GetCurrentThreadId, 8);

  try
    IO.ReadTimeout := GetReceiverFileReadTimeoutMs(ChunkSize);
    ReadStartMs := GetTickCount64;
    PartStream := TFileStream.Create(TempPath, fmCreate);
    try
      IO.ReadStream(PartStream, ChunkSize, False);
    finally
      PartStream.Free;
    end;
    ReadDurationMs := Int64(GetTickCount64 - ReadStartMs);
    UpdateReceiverPerformanceSample(False, ChunkSize, ReadDurationMs);

    if not IsHashVerifyDisabled then
    begin
      HashStartMs := GetTickCount64;
      ActualHash := LowerCase(THashSHA2.GetHashStringFromFile(TempPath));
      HashDurationMs := Int64(GetTickCount64 - HashStartMs);
      UpdateReceiverPerformanceSample(True, ChunkSize, HashDurationMs);
      if not SameText(ActualHash, ExpectedChunkHash) then
      begin
        if TFile.Exists(TempPath) then
          TFile.Delete(TempPath);
        ErrorText := Format('Chunk hash mismatch for %s chunk %d', [RelativePath, ChunkIndex]);
        LogError(ErrorText);
        DebugLog('CHUNK_PART rejected: ' + ErrorText);
        SendAck(IO, False, ErrorText);
        Exit;
      end;
    end;

    if TFile.Exists(PartPath) then
      TFile.Delete(PartPath);
    TFile.Move(TempPath, PartPath);
    ChunkState.MarkChunk(ChunkIndex, ChunkSize);

    SendAck(IO, True, 'CHUNK_PART accepted');
    DebugLog(Format('CHUNK_PART accepted. rel=%s idx=%d',
      [RelativePath, ChunkIndex]));
  except
    on E: Exception do
    begin
      if TFile.Exists(TempPath) then
        TFile.Delete(TempPath);
      ErrorText := Format('Receive chunk error %s[%d]: %s',
        [RelativePath, ChunkIndex, E.Message]);
      LogError(ErrorText);
      DebugLog('CHUNK_PART exception: ' + ErrorText);
      SendAck(IO, False, ErrorText);
    end;
  end;

  SetReceivingFile('');
end;

procedure TForm1.HandleChunkFinalizeCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
  RelativePath: string;
  Session: TReceiveSession;
  ChunkState: TChunkFileState;
  ChunkIndex: Integer;
  PartPath: string;
  TempTargetPath: string;
  ExpectedSize: Int64;
  ExpectedHash: string;
  TargetPath: string;
  DestStream: TFileStream;
  PartStream: TFileStream;
  ActualHash: string;
  ErrorText: string;
  AssembleStartMs: UInt64;
  AssembleDurationMs: Int64;
  HashStartMs: UInt64;
  HashDurationMs: Int64;
begin
  SessionId := JsonGetString(Header, 'session', '');
  RelativePath := ProtocolToPath(JsonGetString(Header, 'rel', ''));
  DebugLog(Format('CHUNK_FINALIZE received. session=%s rel=%s',
    [SessionId, RelativePath]));

  if SessionId = '' then
    raise Exception.Create('Session id is missing in CHUNK_FINALIZE.');
  if RelativePath = '' then
    raise Exception.Create('Relative file path is missing in CHUNK_FINALIZE.');
  if not IsSafeRelativePath(RelativePath) then
    raise Exception.Create('Unsafe file path in CHUNK_FINALIZE: ' + RelativePath);

  Session := GetSession(SessionId);
  if not Assigned(Session) then
    raise Exception.Create('Unknown session: ' + SessionId);

  ChunkState := Session.GetChunkFile(RelativePath);
  if not Assigned(ChunkState) then
    raise Exception.Create('Chunk state is missing in CHUNK_FINALIZE.');

  if not ChunkState.IsComplete then
  begin
    SendAck(IO, False, 'Not all chunks are uploaded yet.');
    DebugLog('CHUNK_FINALIZE rejected: not all chunks uploaded');
    Exit;
  end;

  SetReceivingFile(RelativePath);
  TargetPath := ChunkState.TargetPath;
  ExpectedSize := ChunkState.ExpectedSize;
  ExpectedHash := ChunkState.ExpectedHash;
  TempTargetPath := TargetPath + '.assembling_' + IntToHex(GetCurrentThreadId, 8);

  try
    AssembleStartMs := GetTickCount64;
    DestStream := TFileStream.Create(TempTargetPath, fmCreate);
    try
      for ChunkIndex := 0 to ChunkState.ChunkCount - 1 do
      begin
        PartPath := TPath.Combine(ChunkState.PartsPath, Format('part_%8.8d.bin', [ChunkIndex]));
        if not TFile.Exists(PartPath) then
          raise Exception.CreateFmt('Missing chunk %d.', [ChunkIndex]);

        PartStream := TFileStream.Create(PartPath, fmOpenRead or fmShareDenyWrite);
        try
          DestStream.CopyFrom(PartStream, 0);
        finally
          PartStream.Free;
        end;
        TFile.Delete(PartPath);
      end;
    finally
      DestStream.Free;
    end;
    AssembleDurationMs := Int64(GetTickCount64 - AssembleStartMs);
    UpdateReceiverPerformanceSample(True, ExpectedSize, AssembleDurationMs);

    if TFile.GetSize(TempTargetPath) <> ExpectedSize then
      raise Exception.Create('Final file size mismatch after chunk assembly.');

    if not IsHashVerifyDisabled then
    begin
      HashStartMs := GetTickCount64;
      ActualHash := LowerCase(THashSHA2.GetHashStringFromFile(TempTargetPath));
      HashDurationMs := Int64(GetTickCount64 - HashStartMs);
      UpdateReceiverPerformanceSample(True, ExpectedSize, HashDurationMs);
      if not SameText(ActualHash, ExpectedHash) then
        raise Exception.Create('Final file hash mismatch after chunk assembly.');
    end;

    if TFile.Exists(TargetPath) then
      TFile.Delete(TargetPath);
    TFile.Move(TempTargetPath, TargetPath);

    Session.RemoveChunkFile(RelativePath);
    Session.AddCompletedFile(RelativePath, ExpectedSize);
    QueueReceiverProgressUpdate;

    SendAck(IO, True, 'CHUNK_FINALIZE accepted');
    DebugLog(Format('CHUNK_FINALIZE accepted. rel=%s size=%d',
      [RelativePath, ExpectedSize]));
  except
    on E: Exception do
    begin
      if TFile.Exists(TempTargetPath) then
        TFile.Delete(TempTargetPath);
      ErrorText := Format('Finalize chunk error %s: %s', [RelativePath, E.Message]);
      LogError(ErrorText);
      DebugLog('CHUNK_FINALIZE exception: ' + ErrorText);
      SendAck(IO, False, ErrorText);
    end;
  end;

  SetReceivingFile('');
end;

procedure TForm1.HandleFileCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
  RelativePath: string;
  FileSize: Int64;
  ExpectedHash: string;
  Session: TReceiveSession;
  TargetPath: string;
  TempPath: string;
  FileStream: TFileStream;
  ActualHash: string;
  ErrorText: string;
  ReadStartMs: UInt64;
  ReadDurationMs: Int64;
  HashStartMs: UInt64;
  HashDurationMs: Int64;
begin
  SessionId := JsonGetString(Header, 'session', '');
  RelativePath := ProtocolToPath(JsonGetString(Header, 'rel', ''));
  FileSize := JsonGetInt64(Header, 'size', 0);
  ExpectedHash := LowerCase(JsonGetString(Header, 'hash', ''));
  DebugLog(Format('FILE received. session=%s rel=%s size=%d',
    [SessionId, RelativePath, FileSize]));

  if SessionId = '' then
    raise Exception.Create('Session id is missing in FILE command.');
  if RelativePath = '' then
    raise Exception.Create('Relative file path is missing.');
  if not IsSafeRelativePath(RelativePath) then
    raise Exception.Create('Unsafe file path: ' + RelativePath);
  if FileSize < 0 then
    raise Exception.Create('Invalid file size.');
  if (ExpectedHash = '') and (not IsHashVerifyDisabled) then
    raise Exception.Create('Hash is missing.');

  Session := GetSession(SessionId);
  if not Assigned(Session) then
    raise Exception.Create('Unknown session: ' + SessionId);

  TargetPath := TPath.Combine(Session.BasePath, RelativePath);
  System.SysUtils.ForceDirectories(ExtractFileDir(TargetPath));

  TempPath := TargetPath + '.part_' + IntToHex(GetCurrentThreadId, 8);
  SetReceivingFile(RelativePath);
  try
    IO.ReadTimeout := GetReceiverFileReadTimeoutMs(FileSize);
    ReadStartMs := GetTickCount64;
    FileStream := TFileStream.Create(TempPath, fmCreate);
    try
      IO.ReadStream(FileStream, FileSize, False);
    finally
      FileStream.Free;
    end;
    ReadDurationMs := Int64(GetTickCount64 - ReadStartMs);
    UpdateReceiverPerformanceSample(False, FileSize, ReadDurationMs);

    if not IsHashVerifyDisabled then
    begin
      HashStartMs := GetTickCount64;
      ActualHash := LowerCase(THashSHA2.GetHashStringFromFile(TempPath));
      HashDurationMs := Int64(GetTickCount64 - HashStartMs);
      UpdateReceiverPerformanceSample(True, FileSize, HashDurationMs);
      if not SameText(ExpectedHash, ActualHash) then
      begin
        if TFile.Exists(TempPath) then
          TFile.Delete(TempPath);
        ErrorText := Format('Hash mismatch for %s', [RelativePath]);
        LogError(ErrorText);
        DebugLog('FILE rejected: ' + ErrorText);
        SendAck(IO, False, ErrorText);
        Exit;
      end;
    end;

    if TFile.Exists(TargetPath) then
      TFile.Delete(TargetPath);
    TFile.Move(TempPath, TargetPath);

    Session.AddCompletedFile(RelativePath, FileSize);

    QueueReceiverProgressUpdate;

    SendAck(IO, True, 'FILE accepted');
    DebugLog('FILE accepted: ' + RelativePath);
  except
    on E: Exception do
    begin
      if TFile.Exists(TempPath) then
        TFile.Delete(TempPath);
      ErrorText := Format('Receive file error %s: %s', [RelativePath, E.Message]);
      LogError(ErrorText);
      DebugLog('FILE exception: ' + ErrorText);
      SendAck(IO, False, ErrorText);
    end;
  end;

  SetReceivingFile('');
end;

procedure TForm1.HandleCompleteCommand(const Header: TJSONObject; const IO: TIdIOHandler);
var
  SessionId: string;
begin
  SessionId := JsonGetString(Header, 'session', '');
  if SessionId = '' then
    raise Exception.Create('Session id is missing in COMPLETE command.');
  DebugLog('COMPLETE received. session=' + SessionId);

  TThread.Queue(nil, ReceiverSessionCompletedUI);

  SendAck(IO, True, 'COMPLETE accepted');
  SetActiveSenderPeerIP('');
  DebugLog('COMPLETE accepted. session=' + SessionId);
end;

procedure TForm1.BuildTransferPlan(const RootPath: string; out Directories: TArray<string>;
  out Files: TArray<TFileTransferItem>; out TotalBytes: Int64);
var
  DirList: TList<string>;
  FileList: TList<TFileTransferItem>;
  DirPath: string;
  FilePath: string;
  RelativePath: string;
  Item: TFileTransferItem;
  FileInfo: Int64;
begin
  DirList := TList<string>.Create;
  FileList := TList<TFileTransferItem>.Create;
  try
    for DirPath in TDirectory.GetDirectories(RootPath, '*', TSearchOption.soAllDirectories) do
    begin
      RelativePath := ExtractRelativePath(IncludeTrailingPathDelimiter(RootPath), DirPath);
      if (RelativePath <> '') and (RelativePath <> '.') then
        DirList.Add(RelativePath);
    end;

    TotalBytes := 0;
    for FilePath in TDirectory.GetFiles(RootPath, '*', TSearchOption.soAllDirectories) do
    begin
      RelativePath := ExtractRelativePath(IncludeTrailingPathDelimiter(RootPath), FilePath);
      if (RelativePath = '') or (RelativePath = '.') then
        Continue;
      FileInfo := TFile.GetSize(FilePath);

      Item.FullPath := FilePath;
      Item.RelativePath := RelativePath;
      Item.Size := FileInfo;

      FileList.Add(Item);
      Inc(TotalBytes, FileInfo);
    end;

    Directories := DirList.ToArray;
    Files := FileList.ToArray;
  finally
    FileList.Free;
    DirList.Free;
  end;
end;

function TForm1.DetermineThreadCount(const FileCount: Integer;
  const ParallelMode: TParallelRunMode): Integer;
var
  BaseCount: Integer;
begin
  if FileCount > 1000 then
    BaseCount := 40
  else if FileCount > 150 then
    BaseCount := 30
  else if FileCount >= 30 then
    BaseCount := 15
  else
    BaseCount := 5;

  case ParallelMode of
    prNone:
      Result := 1;
    prMinimal:
      begin
        if FileCount > 1000 then
          Result := 4
        else if FileCount > 150 then
          Result := 3
        else if FileCount >= 30 then
          Result := 2
        else
          Result := 1;
      end;
    prSoft:
      begin
        if FileCount > 1000 then
          Result := 8
        else if FileCount > 150 then
          Result := 6
        else if FileCount >= 30 then
          Result := 4
        else
          Result := 2;
      end;
    prMedium:
      Result := BaseCount;
    prMoreParallel:
      Result := BaseCount * 2;
    prHyperParallel:
      Result := BaseCount * 4;
  else
    Result := BaseCount;
  end;

  if Result < 1 then
    Result := 1;
end;

function TForm1.GetBreakpointIntervalUnits(const ParallelMode: TParallelRunMode): Integer;
begin
  case ParallelMode of
    prNone:
      Result := 10;
    prMinimal:
      Result := 50;
    prSoft:
      Result := 100;
    prMedium:
      Result := 250;
    prMoreParallel:
      Result := 500;
    prHyperParallel:
      Result := 1000;
  else
    Result := 250;
  end;
  if Result < 1 then
    Result := 1;
end;

function TForm1.GetBreakpointUnitsForItem(const Item: TFileTransferItem): Integer;
var
  ChunkCount64: Int64;
begin
  if IsChunkModeForFile(Item) then
  begin
    ChunkCount64 := (Item.Size + CHUNK_SIZE_BYTES - 1) div CHUNK_SIZE_BYTES;
    if ChunkCount64 < 1 then
      ChunkCount64 := 1;
    if ChunkCount64 > MaxInt then
      Result := MaxInt
    else
      Result := Integer(ChunkCount64);
  end
  else
    Result := 1;
end;

function TForm1.DetermineChunkThreadCount(const ChunkCount: Integer;
  const ParallelMode: TParallelRunMode): Integer;
begin
  case ParallelMode of
    prNone: Result := 1;
    prMinimal: Result := 2;
    prSoft: Result := 4;
    prMedium: Result := 6;
    prMoreParallel: Result := 8;
    prHyperParallel: Result := 12;
  else
    Result := 6;
  end;

  if Result < 1 then
    Result := 1;
  if Result > ChunkCount then
    Result := ChunkCount;
  if Result < 1 then
    Result := 1;
end;

procedure TForm1.RunSenderTransfer(const SourceDir, Host: string; const Port: Integer;
  const ParallelMode: TParallelRunMode);
var
  Directories: TArray<string>;
  Files: TArray<TFileTransferItem>;
  TotalBytes: Int64;
  RootName: string;
  SessionId: string;
  ErrorText: string;
  TransferQueue: TThreadedQueue<Integer>;
  Workers: TList<TThread>;
  WorkerIndex: Integer;
  FileIndex: Integer;
  WorkerCount: Integer;
  SuccessCount: Integer;
  FailedCount: Integer;
  Cancelled: Boolean;
  FinalMessage: string;
  CompleteError: string;
  WorkerThread: TThread;
  PendingIndexes: TList<Integer>;
  WaveFailedIndexes: TList<Integer>;
  WaveErrorMap: TDictionary<Integer, string>;
  FailedLock: TCriticalSection;
  SuccessMap: TDictionary<Integer, Byte>;
  SuccessLock: TCriticalSection;
  WaveNo: Integer;
  RetryDelayMs: Integer;
  RemainingErrors: TStringList;
  RemainingErrorMap: TDictionary<Integer, string>;
  RemainingIndex: Integer;
  RemainingError: string;
  NeedBreakpoint: Boolean;
  BreakpointError: string;
  SuccessUnits: Int64;
  LastBreakpointSuccessUnits: Int64;
  BreakpointInterval: Integer;
  WaveIndexes: TList<Integer>;
  WaveUnits: Int64;
  WavePickIndex: Integer;
  WaveItemIndex: Integer;
begin
  Directories := nil;
  Files := nil;
  TransferQueue := nil;
  Workers := nil;
  PendingIndexes := TList<Integer>.Create;
  SuccessMap := TDictionary<Integer, Byte>.Create;
  SuccessLock := TCriticalSection.Create;
  RemainingErrors := TStringList.Create;
  RemainingErrorMap := TDictionary<Integer, string>.Create;
  SuccessCount := 0;
  FailedCount := 0;
  FinalMessage := '';
  WaveNo := 0;
  RetryDelayMs := 500;
  SuccessUnits := 0;
  LastBreakpointSuccessUnits := 0;
  SessionId := TGUID.NewGuid.ToString;

  try
    FSenderParallelMode := ParallelMode;
    BuildTransferPlan(SourceDir, Directories, Files, TotalBytes);
    RootName := ExtractFileName(ExcludeTrailingPathDelimiter(SourceDir));
    if RootName = '' then
      RootName := 'transfer_root';

    FSenderTotalFiles := Length(Files);
    FSenderTotalBytes := TotalBytes;
    FSenderDoneFiles := 0;
    FSenderDoneBytes := 0;
    if Length(Files) < 30 then
      FSenderProgressMode := pmBytes
    else
      FSenderProgressMode := pmFiles;

    ClearFailedTransfersFile;

    TThread.Queue(nil, UpdateSenderProgressUI);

    if not SendBegin(Host, Port, SessionId, RootName, Directories, Length(Files), TotalBytes,
      FSenderProgressMode, ErrorText) then
      raise Exception.Create('BEGIN failed: ' + ErrorText);

    for FileIndex := 0 to High(Files) do
      PendingIndexes.Add(FileIndex);

    while (PendingIndexes.Count > 0) and (TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 0) do
    begin
      Inc(WaveNo);
      DebugLog(Format('Retry wave %d started. pending=%d',
        [WaveNo, PendingIndexes.Count]));

      TransferQueue := nil;
      Workers := TList<TThread>.Create;
      WaveIndexes := TList<Integer>.Create;
      WaveFailedIndexes := TList<Integer>.Create;
      WaveErrorMap := TDictionary<Integer, string>.Create;
      FailedLock := TCriticalSection.Create;
      try
        BreakpointInterval := GetBreakpointIntervalUnits(GetEffectiveParallelMode);
        WaveUnits := 0;
        for WavePickIndex := 0 to PendingIndexes.Count - 1 do
        begin
          WaveItemIndex := PendingIndexes[WavePickIndex];
          WaveIndexes.Add(WaveItemIndex);
          Inc(WaveUnits, GetBreakpointUnitsForItem(Files[WaveItemIndex]));
          if WaveUnits >= BreakpointInterval then
            Break;
        end;
        if WaveIndexes.Count = 0 then
          WaveIndexes.Add(PendingIndexes[0]);

        WorkerCount := DetermineThreadCount(WaveIndexes.Count, GetEffectiveParallelMode);
        if WorkerCount > WaveIndexes.Count then
          WorkerCount := WaveIndexes.Count;
        if WorkerCount < 1 then
          WorkerCount := 1;

        TransferQueue := TThreadedQueue<Integer>.Create(WaveIndexes.Count + WorkerCount + 16, 1000, 250);

        for FileIndex in WaveIndexes do
          TransferQueue.PushItem(FileIndex);
        for WorkerIndex := 1 to WorkerCount do
          TransferQueue.PushItem(-1);

        if WorkerCount = 1 then
        begin
          SenderWorker(TransferQueue, Files, Host, Port, SessionId, WaveFailedIndexes,
            WaveErrorMap, FailedLock, SuccessMap, SuccessLock, @SuccessCount, @FailedCount,
            @SuccessUnits);
        end
        else
        begin
          for WorkerIndex := 1 to WorkerCount do
          begin
            WorkerThread := TThread.CreateAnonymousThread(
              procedure
              begin
                SenderWorker(TransferQueue, Files, Host, Port, SessionId, WaveFailedIndexes,
                  WaveErrorMap, FailedLock, SuccessMap, SuccessLock, @SuccessCount, @FailedCount,
                  @SuccessUnits);
              end);
            WorkerThread.FreeOnTerminate := False;
            Workers.Add(WorkerThread);
            WorkerThread.Start;
          end;

          for WorkerThread in Workers do
            WorkerThread.WaitFor;
        end;

        Cancelled := TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1;
        if Cancelled then
        begin
          PendingIndexes.Clear;
          SuccessLock.Acquire;
          try
            for FileIndex := 0 to High(Files) do
            begin
              if not SuccessMap.ContainsKey(FileIndex) then
                PendingIndexes.Add(FileIndex);
            end;
          finally
            SuccessLock.Release;
          end;

          RemainingErrorMap.Clear;
          for RemainingIndex in PendingIndexes do
          begin
            if not WaveErrorMap.TryGetValue(RemainingIndex, RemainingError) then
              RemainingError := 'Transfer cancelled by user.';
            if RemainingErrorMap.ContainsKey(RemainingIndex) then
              RemainingErrorMap[RemainingIndex] := RemainingError
            else
              RemainingErrorMap.Add(RemainingIndex, RemainingError);
          end;
          SaveFailedTransfersFile(SessionId, PendingIndexes.ToArray, Files, RemainingErrorMap);
          Break;
        end;

        for WavePickIndex := 1 to WaveIndexes.Count do
          PendingIndexes.Delete(0);
        for FileIndex in WaveFailedIndexes do
          PendingIndexes.Add(FileIndex);

        if PendingIndexes.Count > 0 then
        begin
          RemainingErrorMap.Clear;
          for RemainingIndex in PendingIndexes do
          begin
            if not WaveErrorMap.TryGetValue(RemainingIndex, RemainingError) then
              RemainingError := 'Unknown transfer error.';
            if RemainingErrorMap.ContainsKey(RemainingIndex) then
              RemainingErrorMap[RemainingIndex] := RemainingError
            else
              RemainingErrorMap.Add(RemainingIndex, RemainingError);
          end;
          SaveFailedTransfersFile(SessionId, PendingIndexes.ToArray, Files, RemainingErrorMap);
          DebugLog(Format('Retry wave %d finished. still pending=%d',
            [WaveNo, PendingIndexes.Count]));

          NeedBreakpoint := NeedBreakpointFromWaveErrors(WaveFailedIndexes, WaveErrorMap);
          BreakpointInterval := GetBreakpointIntervalUnits(GetEffectiveParallelMode);
          if (not NeedBreakpoint) and
            ((SuccessUnits - LastBreakpointSuccessUnits) >= BreakpointInterval) then
            NeedBreakpoint := True;

          if NeedBreakpoint then
          begin
            if PerformReceiverBreakpoint(Host, Port, SessionId, BreakpointError) then
            begin
              LastBreakpointSuccessUnits := SuccessUnits;
              DebugLog('Receiver breakpoint completed successfully.');
            end
            else
              LogError('Receiver breakpoint failed: ' + BreakpointError);
          end;

          Sleep(RetryDelayMs);
          if RetryDelayMs < 5000 then
            Inc(RetryDelayMs, 250);
        end
        else
        begin
          ClearFailedTransfersFile;
          DebugLog(Format('Retry wave %d finished successfully.', [WaveNo]));
        end;
      finally
        for WorkerThread in Workers do
          WorkerThread.Free;
        Workers.Free;
        TransferQueue.Free;
        WaveIndexes.Free;
        FailedLock.Free;
        WaveErrorMap.Free;
        WaveFailedIndexes.Free;
      end;
    end;

    Cancelled := TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1;
    FailedCount := PendingIndexes.Count;
    if (SuccessCount >= Length(Files)) and (FailedCount = 0) then
      Cancelled := False;

    if (not Cancelled) and (FailedCount = 0) then
      FinalMessage := Format('Total transfered successfullty %d of %d files.',
        [SuccessCount, Length(Files)])
    else
    begin
      RemainingErrors.Clear;
      for RemainingIndex in PendingIndexes do
      begin
        if not RemainingErrorMap.TryGetValue(RemainingIndex, RemainingError) then
          RemainingError := 'Not transferred.';
        RemainingErrors.Add(Files[RemainingIndex].RelativePath + ': ' + RemainingError);
      end;
      FinalMessage := BuildFailureMessage(RemainingErrors, SuccessCount, FailedCount,
        Length(Files), Cancelled);
    end;

    if not SendComplete(Host, Port, SessionId, SuccessCount, Length(Files), Cancelled,
      FinalMessage, CompleteError) then
      LogError('COMPLETE send error: ' + CompleteError);
  except
    on E: Exception do
    begin
      LogError('Sender transfer error: ' + E.Message);
      FinalMessage := 'Transfer failed: ' + E.Message;
    end;
  end;

  SetSendingFile('');

  FStatusLock.Acquire;
  try
    FSenderFinalMessage := FinalMessage;
  finally
    FStatusLock.Release;
  end;
  TThread.Queue(nil, SenderTransferFinishedUI);

  RemainingErrorMap.Free;
  RemainingErrors.Free;
  SuccessLock.Free;
  SuccessMap.Free;
  PendingIndexes.Free;
end;

procedure TForm1.SenderWorker(const Queue: TThreadedQueue<Integer>;
  const Files: TArray<TFileTransferItem>; const Host: string; const Port: Integer;
  const SessionId: string; const FailedIndexes: TList<Integer>;
  const FailedErrorMap: TDictionary<Integer, string>; const FailedLock: TCriticalSection;
  const SuccessMap: TDictionary<Integer, Byte>; const SuccessLock: TCriticalSection;
  const SuccessCounter: PInteger; const FailedCounter: PInteger;
  const SuccessUnitsCounter: PInt64);
var
  Index: Integer;
  QueueSize: Integer;
  WaitResult: TWaitResult;
  Item: TFileTransferItem;
  ErrorText: string;
  IsNewSuccess: Boolean;
  UnitsDone: Integer;
begin
  while True do
  begin
    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
      Break;

    WaitResult := Queue.PopItem(QueueSize, Index);
    if WaitResult <> wrSignaled then
      Continue;

    if Index = -1 then
      Break;

    if (Index < 0) or (Index > High(Files)) then
      Continue;

    Item := Files[Index];
    SetSendingFile(Item.RelativePath);

    if not AcquireSenderWorkerSlot(Length(Files)) then
      Break;
    try
      if SendSingleFileWithRetry(Host, Port, SessionId, Item, 10, ErrorText) then
      begin
        IsNewSuccess := False;
        SuccessLock.Acquire;
        try
          if not SuccessMap.ContainsKey(Index) then
          begin
            SuccessMap.Add(Index, 1);
            IsNewSuccess := True;
          end;
        finally
          SuccessLock.Release;
        end;

        if IsNewSuccess then
        begin
          TInterlocked.Increment(SuccessCounter^);
          TInterlocked.Increment(FSenderDoneFiles);
          TInterlocked.Add(FSenderDoneBytes, Item.Size);
          UnitsDone := GetBreakpointUnitsForItem(Item);
          if UnitsDone < 1 then
            UnitsDone := 1;
          TInterlocked.Add(SuccessUnitsCounter^, UnitsDone);
          TThread.Queue(nil, UpdateSenderProgressUI);
        end;
      end
      else
      begin
        TInterlocked.Increment(FailedCounter^);
        FailedLock.Acquire;
        try
          FailedIndexes.Add(Index);
          if FailedErrorMap.ContainsKey(Index) then
            FailedErrorMap[Index] := ErrorText
          else
            FailedErrorMap.Add(Index, ErrorText);
        finally
          FailedLock.Release;
        end;
      end;
    finally
      ReleaseSenderWorkerSlot;
    end;
  end;
end;

function TForm1.SendBegin(const Host: string; const Port: Integer; const SessionId,
  RootName: string; const Directories: TArray<string>; const FileCount: Integer;
  const TotalBytes: Int64; const ProgressMode: TProgressMode; out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  DirsArray: TJSONArray;
  Dir: string;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';
  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := 30000;
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');

      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'BEGIN');
        Header.AddPair('session', SessionId);
        Header.AddPair('root', RootName);
        Header.AddPair('fileCount', TJSONNumber.Create(FileCount));
        Header.AddPair('totalSize', TJSONNumber.Create(TotalBytes));
        Header.AddPair('progressMode', GetProgressModeName(ProgressMode));

        DirsArray := TJSONArray.Create;
        for Dir in Directories do
          DirsArray.Add(PathToProtocol(Dir));
        Header.AddPair('dirs', DirsArray);

        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for BEGIN.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
      LogError('Send BEGIN error: ' + E.Message);
    end;
  end;
  Client.Free;
end;

function TForm1.SendComplete(const Host: string; const Port: Integer; const SessionId: string;
  const SuccessCount, TotalCount: Integer; const Cancelled: Boolean;
  const MessageText: string; out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';
  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := 10000;
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'COMPLETE');
        Header.AddPair('session', SessionId);
        Header.AddPair('success', TJSONNumber.Create(SuccessCount));
        Header.AddPair('total', TJSONNumber.Create(TotalCount));
        Header.AddPair('cancelled', TJSONBool.Create(Cancelled));
        Header.AddPair('message', MessageText);
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for COMPLETE.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
      LogError('Send COMPLETE error: ' + E.Message);
    end;
  end;
  Client.Free;
end;

function TForm1.SendProbe(const Host: string; const Port: Integer; out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';
  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := 2000;
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'PROBE');
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for PROBE.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
      ErrorText := E.Message;
  end;
  Client.Free;
end;

function TForm1.SendBreakpoint(const Host: string; const Port: Integer; const SessionId: string;
  out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';
  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := 5000;
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'BREAKPOINT');
        Header.AddPair('session', SessionId);
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for BREAKPOINT.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
      ErrorText := E.Message;
  end;
  Client.Free;
end;

function TForm1.PerformReceiverBreakpoint(const Host: string; const Port: Integer;
  const SessionId: string; out ErrorText: string): Boolean;
var
  StartTick: UInt64;
  ProbeError: string;
begin
  Result := False;
  ErrorText := '';

  if not SendBreakpoint(Host, Port, SessionId, ErrorText) then
    Exit(False);

  StartTick := GetTickCount64;
  repeat
    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
    begin
      ErrorText := 'Transfer cancelled by user.';
      Exit(False);
    end;

    if SendProbe(Host, Port, ProbeError) then
      Exit(True);

    if (GetTickCount64 - StartTick) >= SENDER_BREAKPOINT_WAIT_MS then
    begin
      if ProbeError <> '' then
        ErrorText := 'Receiver probe timeout after breakpoint: ' + ProbeError
      else
        ErrorText := 'Receiver probe timeout after breakpoint.';
      Exit(False);
    end;
    Sleep(SENDER_BREAKPOINT_PROBE_INTERVAL_MS);
  until False;
end;

function TForm1.NeedBreakpointFromWaveErrors(const FailedIndexes: TList<Integer>;
  const FailedErrorMap: TDictionary<Integer, string>): Boolean;
var
  Index: Integer;
  ErrText: string;
  ErrLower: string;
  TimeoutCount: Integer;
begin
  Result := False;
  if (not Assigned(FailedIndexes)) or (not Assigned(FailedErrorMap)) then
    Exit;

  TimeoutCount := 0;
  for Index in FailedIndexes do
  begin
    if not FailedErrorMap.TryGetValue(Index, ErrText) then
      Continue;
    ErrLower := LowerCase(ErrText);
    if (Pos('connect timed out', ErrLower) > 0) or
      (Pos('filesync ack timeout', ErrLower) > 0) or
      (Pos('empty ack', ErrLower) > 0) or
      (Pos('invalid ack for filesync', ErrLower) > 0) then
    begin
      Inc(TimeoutCount);
      if TimeoutCount >= 3 then
      begin
        Result := True;
        Exit;
      end;
    end;
  end;
end;

function TForm1.SendSingleFileWithRetry(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; const MaxRetries: Integer;
  out ErrorText: string): Boolean;
var
  Attempt: Integer;
  LastError: string;
  FileHash: string;
  ShouldSkip: Boolean;
begin
  Result := False;
  ErrorText := '';
  if not TFile.Exists(Item.FullPath) then
  begin
    ErrorText := 'File does not exist.';
    LogError('File missing: ' + Item.FullPath);
    Exit;
  end;

  FileHash := LowerCase(THashSHA2.GetHashStringFromFile(Item.FullPath));
  LastError := '';

  for Attempt := 1 to MaxRetries do
  begin
    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
    begin
      ErrorText := 'Transfer cancelled by user.';
      Exit;
    end;
    if not WaitForSenderPauseIfNeeded then
    begin
      ErrorText := 'Transfer cancelled by user.';
      Exit(False);
    end;

    if Attempt > 1 then
    begin
      if LastError <> '' then
        LogError(Format('Retry %d/%d for %s (%s)',
          [Attempt, MaxRetries, Item.RelativePath, LastError]))
      else
        LogError(Format('Retry %d/%d for %s', [Attempt, MaxRetries, Item.RelativePath]));
    end;

    if not QueryFileSync(Host, Port, SessionId, Item, FileHash, ShouldSkip, LastError) then
    begin
      // Fallback: if FILESYNC pre-check is timing out/malformed, try to send file directly.
      if IsFileSyncFallbackError(LastError) then
      begin
        if IsChunkModeForFile(Item) then
        begin
          if SendChunkedFileOnce(Host, Port, SessionId, Item, FileHash, LastError) then
            Exit(True);
        end
        else if SendSingleFileOnce(Host, Port, SessionId, Item, FileHash, LastError) then
          Exit(True);
      end;

      Sleep(GetRetryDelayMs(Attempt, LastError));
      Continue;
    end;

    if ShouldSkip then
      Exit(True);

    if IsChunkModeForFile(Item) then
    begin
      if SendChunkedFileOnce(Host, Port, SessionId, Item, FileHash, LastError) then
        Exit(True);
    end
    else if SendSingleFileOnce(Host, Port, SessionId, Item, FileHash, LastError) then
      Exit(True);

    Sleep(GetRetryDelayMs(Attempt, LastError));
  end;

  ErrorText := LastError;
  if ErrorText = '' then
    ErrorText := 'Unknown send error.';
  LogError('File failed after retries: ' + Item.RelativePath + ' / ' + ErrorText);
end;

function TForm1.SendChunkedFileOnce(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; const FileHash: string;
  out ErrorText: string): Boolean;
var
  ChunkCount: Integer;
  Chunks: TArray<TChunkTransferItem>;
  ChunkIdx: Integer;
  Offset: Int64;
  CurrentChunkSize: Int64;
  ChunkQueue: TThreadedQueue<Integer>;
  ChunkWorkers: TList<TThread>;
  ChunkWorkerCount: Integer;
  Worker: TThread;
  ChunkErrors: TStringList;
  ChunkErrorsLock: TCriticalSection;
  ChunkGateLock: TCriticalSection;
  ActiveChunkWorkers: Integer;
  LocalFailFlag: Integer;
  ChunkError: string;
begin
  ErrorText := '';
  ChunkQueue := nil;
  ChunkWorkers := TList<TThread>.Create;
  ChunkErrors := TStringList.Create;
  ChunkErrorsLock := TCriticalSection.Create;
  ChunkGateLock := TCriticalSection.Create;
  ActiveChunkWorkers := 0;
  LocalFailFlag := 0;

  try
    ChunkCount := Integer((Item.Size + CHUNK_SIZE_BYTES - 1) div CHUNK_SIZE_BYTES);
    if ChunkCount <= 1 then
    begin
      Result := SendSingleFileOnce(Host, Port, SessionId, Item, FileHash, ErrorText);
      Exit;
    end;

    SetLength(Chunks, ChunkCount);
    Offset := 0;
    for ChunkIdx := 0 to ChunkCount - 1 do
    begin
      CurrentChunkSize := Item.Size - Offset;
      if CurrentChunkSize > CHUNK_SIZE_BYTES then
        CurrentChunkSize := CHUNK_SIZE_BYTES;

      Chunks[ChunkIdx].Index := ChunkIdx;
      Chunks[ChunkIdx].Offset := Offset;
      Chunks[ChunkIdx].Size := CurrentChunkSize;
      Inc(Offset, CurrentChunkSize);
    end;

    if not SendChunkBegin(Host, Port, SessionId, Item, FileHash, ChunkCount,
      CHUNK_SIZE_BYTES, ErrorText) then
      Exit(False);

    ChunkWorkerCount := DetermineChunkThreadCount(ChunkCount, GetEffectiveParallelMode);
    if ChunkWorkerCount <= 1 then
    begin
      for ChunkIdx := 0 to ChunkCount - 1 do
      begin
        if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
        begin
          ErrorText := 'Transfer cancelled by user.';
          Exit(False);
        end;

        if not SendChunkPartWithRetry(Host, Port, SessionId, Item, Chunks[ChunkIdx], 10,
          ChunkError) then
        begin
          ErrorText := Format('chunk %d: %s', [ChunkIdx, ChunkError]);
          Exit(False);
        end;
      end;

      if not SendChunkFinalize(Host, Port, SessionId, Item, ErrorText) then
        Exit(False);
      Result := True;
      Exit;
    end;

    ChunkQueue := TThreadedQueue<Integer>.Create(ChunkCount + ChunkWorkerCount + 16, 1000, 250);

    for ChunkIdx := 0 to ChunkCount - 1 do
      ChunkQueue.PushItem(ChunkIdx);
    for ChunkIdx := 1 to ChunkWorkerCount do
      ChunkQueue.PushItem(-1);

    for ChunkIdx := 1 to ChunkWorkerCount do
    begin
      Worker := TThread.CreateAnonymousThread(
        procedure
        var
          LocalChunkIndex: Integer;
          LocalQueueSize: Integer;
          AllowedChunkWorkers: Integer;
          WaitResult: TWaitResult;
          LocalError: string;
          SlotTaken: Boolean;
        begin
          while True do
          begin
            if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
              Break;
            if TInterlocked.CompareExchange(LocalFailFlag, 0, 0) = 1 then
              Break;

            SlotTaken := False;
            while not SlotTaken do
            begin
              if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
                Break;
              if TInterlocked.CompareExchange(LocalFailFlag, 0, 0) = 1 then
                Break;

              AllowedChunkWorkers := DetermineChunkThreadCount(ChunkCount, GetEffectiveParallelMode);
              if AllowedChunkWorkers < 1 then
                AllowedChunkWorkers := 1;

              ChunkGateLock.Acquire;
              try
                if ActiveChunkWorkers < AllowedChunkWorkers then
                begin
                  Inc(ActiveChunkWorkers);
                  SlotTaken := True;
                end;
              finally
                ChunkGateLock.Release;
              end;

              if not SlotTaken then
                Sleep(30);
            end;

            if not SlotTaken then
              Break;

            try
              WaitResult := ChunkQueue.PopItem(LocalQueueSize, LocalChunkIndex);
              if WaitResult <> wrSignaled then
                Continue;

              if LocalChunkIndex = -1 then
                Break;

              if not SendChunkPartWithRetry(Host, Port, SessionId, Item,
                Chunks[LocalChunkIndex], 10, LocalError) then
              begin
                TInterlocked.Exchange(LocalFailFlag, 1);
                ChunkErrorsLock.Acquire;
                try
                  if ChunkErrors.Count < 10 then
                    ChunkErrors.Add(Format('chunk %d: %s', [LocalChunkIndex, LocalError]));
                finally
                  ChunkErrorsLock.Release;
                end;
                Break;
              end;
            finally
              ChunkGateLock.Acquire;
              try
                if ActiveChunkWorkers > 0 then
                  Dec(ActiveChunkWorkers);
              finally
                ChunkGateLock.Release;
              end;
            end;

            if TInterlocked.CompareExchange(LocalFailFlag, 0, 0) = 1 then
              Break;
          end;
        end);
      Worker.FreeOnTerminate := False;
      ChunkWorkers.Add(Worker);
      Worker.Start;
    end;

    for Worker in ChunkWorkers do
      Worker.WaitFor;

    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
    begin
      ErrorText := 'Transfer cancelled by user.';
      Exit(False);
    end;

    if TInterlocked.CompareExchange(LocalFailFlag, 0, 0) = 1 then
    begin
      ChunkErrorsLock.Acquire;
      try
        if ChunkErrors.Count > 0 then
          ChunkError := ChunkErrors[0]
        else
          ChunkError := 'Chunk transfer failed.';
      finally
        ChunkErrorsLock.Release;
      end;
      ErrorText := ChunkError;
      Exit(False);
    end;

    if not SendChunkFinalize(Host, Port, SessionId, Item, ErrorText) then
      Exit(False);

    Result := True;
  finally
    for Worker in ChunkWorkers do
      Worker.Free;
    ChunkQueue.Free;
    ChunkGateLock.Free;
    ChunkErrorsLock.Free;
    ChunkErrors.Free;
    ChunkWorkers.Free;
  end;
end;

function TForm1.SendChunkBegin(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; const FileHash: string;
  const ChunkCount: Integer; const ChunkSize: Int64; out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';

  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := 20000;
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'CHUNK_BEGIN');
        Header.AddPair('session', SessionId);
        Header.AddPair('rel', PathToProtocol(Item.RelativePath));
        Header.AddPair('size', TJSONNumber.Create(Item.Size));
        Header.AddPair('hash', FileHash);
        Header.AddPair('chunkCount', TJSONNumber.Create(ChunkCount));
        Header.AddPair('chunkSize', TJSONNumber.Create(ChunkSize));
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for CHUNK_BEGIN.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
    end;
  end;
  Client.Free;
end;

function TForm1.SendChunkPartWithRetry(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; const Chunk: TChunkTransferItem;
  const MaxRetries: Integer; out ErrorText: string): Boolean;
var
  Attempt: Integer;
  LastError: string;
begin
  Result := False;
  ErrorText := '';
  LastError := '';

  for Attempt := 1 to MaxRetries do
  begin
    if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
    begin
      ErrorText := 'Transfer cancelled by user.';
      Exit(False);
    end;
    if not WaitForSenderPauseIfNeeded then
    begin
      ErrorText := 'Transfer cancelled by user.';
      Exit(False);
    end;

    if Attempt > 1 then
    begin
      if LastError <> '' then
        LogError(Format('Retry %d/%d for %s chunk %d (%s)',
          [Attempt, MaxRetries, Item.RelativePath, Chunk.Index, LastError]))
      else
        LogError(Format('Retry %d/%d for %s chunk %d',
          [Attempt, MaxRetries, Item.RelativePath, Chunk.Index]));
    end;

    if SendChunkPartOnce(Host, Port, SessionId, Item, Chunk, LastError) then
      Exit(True);

    Sleep(GetRetryDelayMs(Attempt, LastError));
  end;

  ErrorText := LastError;
  if ErrorText = '' then
    ErrorText := 'Unknown chunk send error.';
  LogError(Format('Chunk failed after retries: %s chunk %d / %s',
    [Item.RelativePath, Chunk.Index, ErrorText]));
end;

function TForm1.SendChunkPartOnce(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; const Chunk: TChunkTransferItem;
  out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  SourceStream: TFileStream;
  ChunkBuffer: TIdBytes;
  ChunkLength: Integer;
  ChunkReadCount: Integer;
  ChunkHashValue: string;
  HashStream: TMemoryStream;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';
  if (Chunk.Size <= 0) or (Chunk.Size > MaxInt) then
  begin
    ErrorText := 'Invalid chunk size.';
    Exit(False);
  end;
  ChunkLength := Integer(Chunk.Size);
  SetLength(ChunkBuffer, ChunkLength);

  SourceStream := TFileStream.Create(Item.FullPath, fmOpenRead or fmShareDenyWrite);
  try
    SourceStream.Position := Chunk.Offset;
    SourceStream.ReadBuffer(ChunkBuffer[0], ChunkLength);
  finally
    SourceStream.Free;
  end;

  HashStream := TMemoryStream.Create;
  try
    HashStream.WriteBuffer(ChunkBuffer[0], ChunkLength);
    HashStream.Position := 0;
    ChunkHashValue := LowerCase(THashSHA2.GetHashString(HashStream));
  finally
    HashStream.Free;
  end;

  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := GetReceiverFileReadTimeoutMs(Chunk.Size);
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'CHUNK_PART');
        Header.AddPair('session', SessionId);
        Header.AddPair('rel', PathToProtocol(Item.RelativePath));
        Header.AddPair('chunkIndex', TJSONNumber.Create(Chunk.Index));
        Header.AddPair('chunkSize', TJSONNumber.Create(Chunk.Size));
        Header.AddPair('chunkHash', ChunkHashValue);
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      ChunkReadCount := Length(ChunkBuffer);
      if ChunkReadCount > 0 then
        IO.Write(ChunkBuffer, ChunkReadCount);

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for CHUNK_PART.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
    end;
  end;
  Client.Free;
end;

function TForm1.SendChunkFinalize(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';

  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := GetReceiverFileReadTimeoutMs(Item.Size);
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'CHUNK_FINALIZE');
        Header.AddPair('session', SessionId);
        Header.AddPair('rel', PathToProtocol(Item.RelativePath));
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for CHUNK_FINALIZE.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;

      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
    end;
  end;
  Client.Free;
end;

function TForm1.QueryFileSync(const Host: string; const Port: Integer; const SessionId: string;
  const Item: TFileTransferItem; const FileHash: string; out ShouldSkip: Boolean;
  out ErrorText: string): Boolean;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  AckLine: string;
  AckLogPreview: string;
  AckOk: Boolean;
  AckMessage: string;
  AckAction: string;
begin
  Result := False;
  ShouldSkip := False;
  ErrorText := '';

  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := GetFileSyncAckTimeoutMs(Item.Size);
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');
      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'FILESYNC');
        Header.AddPair('session', SessionId);
        Header.AddPair('rel', PathToProtocol(Item.RelativePath));
        Header.AddPair('size', TJSONNumber.Create(Item.Size));
        Header.AddPair('hash', FileHash);
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      AckLine := IO.ReadLn;
      if (AckLine = '') and IO.ReadLnTimedOut then
      begin
        ErrorText := Format('FILESYNC ACK timeout after %d ms.', [Client.ReadTimeout]);
        Exit;
      end;
      if Trim(AckLine) = '' then
      begin
        ErrorText := 'Empty ACK for FILESYNC command.';
        Exit;
      end;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLineEx(AckLine, AckOk, AckMessage, AckAction) then
      begin
        AckLogPreview := StringReplace(AckLine, #13, '\r', [rfReplaceAll]);
        AckLogPreview := StringReplace(AckLogPreview, #10, '\n', [rfReplaceAll]);
        if Length(AckLogPreview) > 200 then
          AckLogPreview := Copy(AckLogPreview, 1, 200) + '...';
        ErrorText := 'Invalid ACK for FILESYNC command. Raw: ' + AckLogPreview;
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;

      ShouldSkip := SameText(AckAction, 'SKIP');
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
    end;
  end;
  Client.Free;
end;

function TForm1.SendSingleFileOnce(const Host: string; const Port: Integer;
  const SessionId: string; const Item: TFileTransferItem; const FileHash: string;
  out ErrorText: string): Boolean;
const
  BUFFER_SIZE = 64 * 1024;
var
  Client: TIdTCPClient;
  IO: TIdIOHandler;
  Header: TJSONObject;
  SourceStream: TFileStream;
  Buffer: TIdBytes;
  ReadCount: Integer;
  AckLine: string;
  AckOk: Boolean;
  AckMessage: string;
begin
  Result := False;
  ErrorText := '';
  Client := TIdTCPClient.Create(nil);
  try
    Client.Host := Host;
    Client.Port := Port;
    Client.ConnectTimeout := SENDER_CONNECT_TIMEOUT_MS;
    Client.ReadTimeout := GetReceiverFileReadTimeoutMs(Item.Size);
    Client.Connect;
    try
      IO := Client.IOHandler;
      IO.DefStringEncoding := IndyTextEncoding_UTF8;

      IO.WriteLn('FFT1');

      Header := TJSONObject.Create;
      try
        Header.AddPair('cmd', 'FILE');
        Header.AddPair('session', SessionId);
        Header.AddPair('rel', PathToProtocol(Item.RelativePath));
        Header.AddPair('size', TJSONNumber.Create(Item.Size));
        Header.AddPair('hash', FileHash);
        IO.WriteLn(Header.ToJSON);
      finally
        Header.Free;
      end;

      SourceStream := TFileStream.Create(Item.FullPath, fmOpenRead or fmShareDenyWrite);
      try
        SetLength(Buffer, BUFFER_SIZE);
        while SourceStream.Position < SourceStream.Size do
        begin
          if TInterlocked.CompareExchange(FSenderCancelFlag, 0, 0) = 1 then
            raise Exception.Create('Transfer cancelled by user.');

          ReadCount := SourceStream.Read(Buffer[0], BUFFER_SIZE);
          if ReadCount <= 0 then
            Break;
          IO.Write(Buffer, ReadCount);
        end;
      finally
        SourceStream.Free;
      end;

      AckLine := IO.ReadLn;
      ApplyReceiverParallelHintFromAck(AckLine);
      if not ParseAckLine(AckLine, AckOk, AckMessage) then
      begin
        ErrorText := 'Invalid ACK for FILE command.';
        Exit;
      end;
      if not AckOk then
      begin
        ErrorText := AckMessage;
        Exit;
      end;
      Result := True;
    finally
      Client.Disconnect;
    end;
  except
    on E: Exception do
    begin
      ErrorText := E.Message;
    end;
  end;
  Client.Free;
end;

function TForm1.ParseAckLine(const AckLine: string; out Ok: Boolean;
  out MessageText: string): Boolean;
var
  ActionText: string;
begin
  Result := ParseAckLineEx(AckLine, Ok, MessageText, ActionText);
end;

function TForm1.ParseAckLineEx(const AckLine: string; out Ok: Boolean;
  out MessageText: string; out ActionText: string): Boolean;
var
  AckValue: TJSONValue;
  AckObj: TJSONObject;
  LineText: string;
begin
  Result := False;
  Ok := False;
  MessageText := '';
  ActionText := '';
  AckObj := nil;
  LineText := Trim(AckLine);
  if LineText = '' then
    Exit;

  AckValue := TJSONObject.ParseJSONValue(LineText);
  try
    if not (AckValue is TJSONObject) then
      Exit;
    AckObj := TJSONObject(AckValue);
    AckValue := nil;

    if not Assigned(AckObj) then
      Exit;
    Ok := JsonGetBool(AckObj, 'ok', False);
    MessageText := JsonGetString(AckObj, 'message', '');
    ActionText := JsonGetString(AckObj, 'action', '');
    Result := True;
  finally
    AckValue.Free;
    AckObj.Free;
  end;
end;

procedure TForm1.UpdateSenderProgressUI;
var
  Percent: Integer;
begin
  if FSenderProgressMode = pmBytes then
    Percent := CalcPercentInt64(FSenderDoneBytes, FSenderTotalBytes)
  else
    Percent := CalcPercentInt(FSenderDoneFiles, FSenderTotalFiles);

  pbSender.Position := Percent;
  lblSenderProgress.Caption := Format('Sender progress (%d%%)', [Percent]);
end;

procedure TForm1.UpdateReceiverProgressUI;
var
  Session: TReceiveSession;
  ReceivedFiles: Integer;
  ExpectedFiles: Integer;
  ReceivedBytes: Int64;
  TotalBytes: Int64;
  Mode: TProgressMode;
  Percent: Integer;
begin
  if FActiveReceiveSessionId = '' then
    Exit;

  Session := GetSession(FActiveReceiveSessionId);
  if not Assigned(Session) then
    Exit;

  Session.Snapshot(ReceivedFiles, ExpectedFiles, ReceivedBytes, TotalBytes, Mode);
  if Mode = pmBytes then
    Percent := CalcPercentInt64(ReceivedBytes, TotalBytes)
  else
    Percent := CalcPercentInt(ReceivedFiles, ExpectedFiles);

  pbReceiver.Position := Percent;
  lblReceiverProgress.Caption := Format('Receiver progress (%d%%)', [Percent]);
end;

procedure TForm1.ReceiverSessionStartedUI;
begin
  ResetReceiverProgress;
  RefreshCombinedStatus;
end;

procedure TForm1.ReceiverSessionCompletedUI;
begin
  UpdateReceiverProgressUI;
  RefreshCombinedStatus;
end;

procedure TForm1.SenderTransferFinishedUI;
var
  FinalMessage: string;
begin
  FStatusLock.Acquire;
  try
    FinalMessage := FSenderFinalMessage;
  finally
    FStatusLock.Release;
  end;

  UpdateSenderProgressUI;
  ShowMessage(FinalMessage);
  SetSenderButtonsState(False);
  FSenderWorkerSlotsLock.Acquire;
  try
    FSenderActiveWorkers := 0;
  finally
    FSenderWorkerSlotsLock.Release;
  end;
  FSenderWorking := False;
  RefreshCombinedStatus;
end;

procedure TForm1.SetSendingFile(const RelativePath: string);
var
  NeedsRefresh: Boolean;
begin
  NeedsRefresh := False;
  FStatusLock.Acquire;
  try
    if FCurrentSendingFile <> RelativePath then
    begin
      FCurrentSendingFile := RelativePath;
      NeedsRefresh := True;
    end;
  finally
    FStatusLock.Release;
  end;
  if NeedsRefresh then
    QueueStatusRefresh;
end;

procedure TForm1.SetReceivingFile(const RelativePath: string);
var
  NeedsRefresh: Boolean;
begin
  NeedsRefresh := False;
  FStatusLock.Acquire;
  try
    if FCurrentReceivingFile <> RelativePath then
    begin
      FCurrentReceivingFile := RelativePath;
      NeedsRefresh := True;
    end;
  finally
    FStatusLock.Release;
  end;
  if NeedsRefresh then
    QueueStatusRefresh;
end;

procedure TForm1.QueueStatusRefresh;
begin
  if TInterlocked.CompareExchange(FStatusRefreshQueued, 1, 0) <> 0 then
    Exit;

  TThread.Queue(nil,
    procedure
    begin
      try
        RefreshCombinedStatus;
      finally
        TInterlocked.Exchange(FStatusRefreshQueued, 0);
      end;
    end);
end;

procedure TForm1.QueueReceiverProgressUpdate;
begin
  if TInterlocked.CompareExchange(FReceiverProgressQueued, 1, 0) <> 0 then
    Exit;

  TThread.Queue(nil,
    procedure
    begin
      try
        UpdateReceiverProgressUI;
      finally
        TInterlocked.Exchange(FReceiverProgressQueued, 0);
      end;
    end);
end;

procedure TForm1.RefreshCombinedStatus;
var
  SendText: string;
  ReceiveText: string;
begin
  FStatusLock.Acquire;
  try
    SendText := FCurrentSendingFile;
    ReceiveText := FCurrentReceivingFile;
  finally
    FStatusLock.Release;
  end;

  if (SendText <> '') and (ReceiveText <> '') then
    lblStatus.Caption := Format('Sending %s and receiving %s', [SendText, ReceiveText])
  else if SendText <> '' then
    lblStatus.Caption := 'Sending ' + SendText
  else if ReceiveText <> '' then
    lblStatus.Caption := 'Receiving ' + ReceiveText
  else if FSenderWorking or FReceiverRunning then
    lblStatus.Caption := 'Ready'
  else
    lblStatus.Caption := 'Standby';
end;

procedure TForm1.SetSenderButtonsState(const IsTransferring: Boolean);
begin
  btnStartTransfer.Visible := not IsTransferring;
  btnStartTransfer.Enabled := not IsTransferring;
  btnBreakTransfer.Visible := IsTransferring;
  btnBreakTransfer.Enabled := IsTransferring;
  if IsTransferring then
    UpdateThrottleStatusCaption(Format('Throttle Status: waiting for receiver feedback. Parallel Run in %s mode.',
      [ParallelRunModeToCaption(FSenderParallelMode)]))
  else
    UpdateThrottleStatusCaption('Throttle Status: Standby.');
end;

procedure TForm1.ResetSenderProgress;
begin
  pbSender.Position := 0;
  lblSenderProgress.Caption := 'Sender progress (0%)';
end;

procedure TForm1.ResetReceiverProgress;
begin
  pbReceiver.Position := 0;
  lblReceiverProgress.Caption := 'Receiver progress (0%)';
end;

procedure TForm1.LogError(const Msg: string);
var
  LogPath: string;
  LogLine: string;
  MsgLower: string;
begin
  MsgLower := LowerCase(Msg);
  if (Pos('invalid protocol signature', MsgLower) > 0) or
    (Pos('invalid json payload', MsgLower) > 0) then
    Exit;

  LogPath := TPath.Combine(TPath.GetDirectoryName(ParamStr(0)), 'logs.txt');
  LogLine := FormatDateTime('yyyy-mm-dd hh:nn:ss.zzz', Now) + ' ' + Msg + sLineBreak;
  FLogLock.Acquire;
  try
    TFile.AppendAllText(LogPath, LogLine, TEncoding.UTF8);
  finally
    FLogLock.Release;
  end;
end;

procedure TForm1.DebugLog(const Msg: string);
var
  LogPath: string;
  LogLine: string;
begin
  if TInterlocked.CompareExchange(FDebugLogFlag, 0, 0) = 0 then
    Exit;

  LogPath := TPath.Combine(TPath.GetDirectoryName(ParamStr(0)), 'debug.log');
  LogLine := FormatDateTime('yyyy-mm-dd hh:nn:ss.zzz', Now) +
    Format(' [TID:%d] %s', [GetCurrentThreadId, Msg]) + sLineBreak;
  FLogLock.Acquire;
  try
    TFile.AppendAllText(LogPath, LogLine, TEncoding.UTF8);
  finally
    FLogLock.Release;
  end;
end;

procedure TForm1.QueueReceiverServerRestart;
begin
  if TInterlocked.CompareExchange(FReceiverRestartPending, 1, 0) <> 0 then
    Exit;

  TThread.CreateAnonymousThread(
    procedure
    begin
      try
        Sleep(80);
        TThread.Synchronize(nil,
          procedure
          begin
            try
              if FReceiverRunning then
              begin
                DebugLog('Receiver breakpoint restart started.');
                StopServer;
                StartServer;
                DebugLog('Receiver breakpoint restart completed.');
              end;
            except
              on E: Exception do
                LogError('Receiver breakpoint restart error: ' + E.Message);
            end;
          end);
      finally
        TInterlocked.Exchange(FReceiverRestartPending, 0);
      end;
    end).Start;
end;

function TForm1.GetPeerIP(const IO: TIdIOHandler): string;
begin
  Result := '';
  if not Assigned(IO) then
    Exit;
  if (IO is TIdIOHandlerSocket) and Assigned(TIdIOHandlerSocket(IO).Binding) then
    Result := Trim(TIdIOHandlerSocket(IO).Binding.PeerIP);
end;

function TForm1.IsReceiverPeerAllowed(const PeerIP: string): Boolean;
var
  AllowedPeer: string;
begin
  Result := True;
  if Trim(PeerIP) = '' then
    Exit;

  AllowedPeer := '';
  FReceiverPeerLock.Acquire;
  try
    AllowedPeer := Trim(FActiveSenderPeerIP);
  finally
    FReceiverPeerLock.Release;
  end;

  if AllowedPeer = '' then
    Exit(True);
  Result := SameText(AllowedPeer, Trim(PeerIP));
end;

procedure TForm1.SetActiveSenderPeerIP(const PeerIP: string);
begin
  FReceiverPeerLock.Acquire;
  try
    FActiveSenderPeerIP := Trim(PeerIP);
  finally
    FReceiverPeerLock.Release;
  end;
end;

function TForm1.IsHashVerifyDisabled: Boolean;
begin
  Result := TInterlocked.CompareExchange(FReceiverDisableHashVerifyFlag, 0, 0) = 1;
end;

function TForm1.TryParsePort(const Text: string; out Port: Integer): Boolean;
begin
  Port := StrToIntDef(Trim(Text), 0);
  Result := (Port > 0) and (Port <= 65535);
end;

function TForm1.GetProgressModeName(const Mode: TProgressMode): string;
begin
  if Mode = pmBytes then
    Exit('bytes');
  Result := 'files';
end;

function TForm1.GetReceiverFileReadTimeoutMs(const FileSize: Int64): Integer;
var
  ExpectedSec: Int64;
  TimeoutSec: Int64;
  MaxSafeSec: Int64;
begin
  // Timeout budget is based on 10 Mbit/s per stream.
  // We use x2 reserve + 60 seconds for network jitter/retries at socket level.
  if FileSize <= 0 then
    Exit(60 * 1000);

  ExpectedSec := (FileSize * 8 + STREAM_SPEED_BITS_PER_SEC - 1) div STREAM_SPEED_BITS_PER_SEC;
  TimeoutSec := ExpectedSec * 2 + 60;

  if TimeoutSec < 60 then
    TimeoutSec := 60;

  MaxSafeSec := MaxInt div 1000;
  if TimeoutSec > MaxSafeSec then
    TimeoutSec := MaxSafeSec;

  Result := Integer(TimeoutSec * 1000);
end;

function TForm1.GetFileSyncAckTimeoutMs(const FileSize: Int64): Integer;
var
  HashSec: Int64;
  TimeoutSec: Int64;
begin
  TimeoutSec := SENDER_FILESYNC_ACK_TIMEOUT_MIN_MS div 1000;
  if TimeoutSec < 1 then
    TimeoutSec := 1;

  if FileSize > 0 then
  begin
    HashSec := (FileSize + FILESYNC_HASH_BYTES_PER_SEC_EST - 1) div FILESYNC_HASH_BYTES_PER_SEC_EST;
    TimeoutSec := TimeoutSec + HashSec;
  end;

  if TimeoutSec < (SENDER_FILESYNC_ACK_TIMEOUT_MIN_MS div 1000) then
    TimeoutSec := SENDER_FILESYNC_ACK_TIMEOUT_MIN_MS div 1000;
  if TimeoutSec > (SENDER_FILESYNC_ACK_TIMEOUT_MAX_MS div 1000) then
    TimeoutSec := SENDER_FILESYNC_ACK_TIMEOUT_MAX_MS div 1000;

  Result := Integer(TimeoutSec * 1000);
end;

function TForm1.IsFileSyncFallbackError(const ErrorText: string): Boolean;
var
  L: string;
begin
  L := LowerCase(Trim(ErrorText));
  Result := (Pos('filesync ack timeout', L) > 0) or
    (Pos('empty ack for filesync', L) > 0) or
    (Pos('invalid ack for filesync', L) > 0);
end;

function TForm1.GetRetryDelayMs(const Attempt: Integer; const LastError: string): Integer;
var
  ErrLower: string;
begin
  ErrLower := LowerCase(Trim(LastError));

  if (Pos('connect timed out', ErrLower) > 0) or
    (Pos('timed out while waiting for connection', ErrLower) > 0) or
    (Pos('ack timeout', ErrLower) > 0) then
  begin
    Result := 1000 * Attempt;
    if Result < 1000 then
      Result := 1000;
    if Result > 15000 then
      Result := 15000;
    Exit;
  end;

  if (Pos('connection refused', ErrLower) > 0) or
    (Pos('actively refused', ErrLower) > 0) then
  begin
    Result := 500 * Attempt;
    if Result < 500 then
      Result := 500;
    if Result > 8000 then
      Result := 8000;
    Exit;
  end;

  if (Pos('empty ack', ErrLower) > 0) or
    (Pos('invalid ack for filesync', ErrLower) > 0) then
  begin
    Result := 750 * Attempt;
    if Result < 750 then
      Result := 750;
    if Result > 10000 then
      Result := 10000;
    Exit;
  end;

  Result := 150 * Attempt;
  if Result > 5000 then
    Result := 5000;
end;

function TForm1.GetSelectedParallelRunMode: TParallelRunMode;
begin
  case rgParallelRun.ItemIndex of
    0: Result := prNone;
    1: Result := prMinimal;
    2: Result := prSoft;
    4: Result := prMoreParallel;
    5: Result := prHyperParallel;
  else
    Result := prMedium;
  end;
end;

function TForm1.IsChunkModeForFile(const Item: TFileTransferItem): Boolean;
begin
  Result := FSenderChunkLargeFiles and (Item.Size > CHUNK_THRESHOLD_BYTES);
end;

function TForm1.PathToProtocol(const RelativePath: string): string;
begin
  Result := StringReplace(RelativePath, '\', '/', [rfReplaceAll]);
end;

function TForm1.ProtocolToPath(const RelativePath: string): string;
begin
  Result := StringReplace(RelativePath, '/', '\', [rfReplaceAll]);
end;

function TForm1.IsSafeRelativePath(const RelativePath: string): Boolean;
var
  Clean: string;
  Parts: TArray<string>;
  Part: string;
begin
  Clean := Trim(ProtocolToPath(RelativePath));
  if Clean = '' then
    Exit(False);
  if TPath.IsPathRooted(Clean) then
    Exit(False);
  if (Pos(':', Clean) > 0) or Clean.StartsWith('\') then
    Exit(False);

  Parts := Clean.Split(['\', '/']);
  for Part in Parts do
  begin
    if (Part = '') or (Part = '.') then
      Continue;
    if Part = '..' then
      Exit(False);
  end;
  Result := True;
end;

function TForm1.GetSession(const SessionId: string): TReceiveSession;
begin
  Result := nil;
  FSessionsLock.Acquire;
  try
    if not FReceiveSessions.TryGetValue(SessionId, Result) then
      Result := nil;
  finally
    FSessionsLock.Release;
  end;
end;

procedure TForm1.UpsertSession(const SessionId, RootFolderName, BasePath: string;
  const ExpectedFiles: Integer; const TotalBytes: Int64; const ProgressMode: TProgressMode);
var
  Existing: TReceiveSession;
  Session: TReceiveSession;
begin
  FSessionsLock.Acquire;
  try
    if FReceiveSessions.TryGetValue(SessionId, Existing) then
      FReceiveSessions.Remove(SessionId);

    Session := TReceiveSession.Create;
    Session.SessionId := SessionId;
    Session.RootFolderName := RootFolderName;
    Session.BasePath := BasePath;
    Session.ExpectedFiles := ExpectedFiles;
    Session.TotalBytes := TotalBytes;
    Session.ProgressMode := ProgressMode;
    FReceiveSessions.Add(SessionId, Session);
  finally
    FSessionsLock.Release;
  end;
end;

function TForm1.GetFailedTransfersFilePath: string;
begin
  Result := TPath.Combine(TPath.GetDirectoryName(ParamStr(0)), 'failed_transfers.txt');
end;

procedure TForm1.SaveFailedTransfersFile(const SessionId: string;
  const FailedIndexes: TArray<Integer>; const Files: TArray<TFileTransferItem>;
  const FailedErrorMap: TDictionary<Integer, string>);
var
  Report: TStringList;
  FailedIndex: Integer;
  ErrorText: string;
begin
  Report := TStringList.Create;
  try
    try
      Report.Add('# session=' + SessionId);
      Report.Add('# generated=' + FormatDateTime('yyyy-mm-dd hh:nn:ss', Now));
      Report.Add('# pending=' + IntToStr(Length(FailedIndexes)));
      Report.Add('# format=relativePath|error');

      for FailedIndex in FailedIndexes do
      begin
        if (FailedIndex < 0) or (FailedIndex > High(Files)) then
          Continue;

        ErrorText := '';
        if Assigned(FailedErrorMap) then
          FailedErrorMap.TryGetValue(FailedIndex, ErrorText);
        Report.Add(Files[FailedIndex].RelativePath + '|' + ErrorText);
      end;

      TFile.WriteAllText(GetFailedTransfersFilePath, Report.Text, TEncoding.UTF8);
    except
      on E: Exception do
        LogError('Failed to save failed_transfers.txt: ' + E.Message);
    end;
  finally
    Report.Free;
  end;
end;

procedure TForm1.ClearFailedTransfersFile;
var
  Path: string;
begin
  Path := GetFailedTransfersFilePath;
  if TFile.Exists(Path) then
  begin
    try
      TFile.Delete(Path);
    except
      on E: Exception do
        LogError('Failed to delete failed_transfers.txt: ' + E.Message);
    end;
  end;
end;

function TForm1.BuildFailureMessage(const Errors: TStringList; const SuccessCount, FailedCount,
  TotalCount: Integer; const Cancelled: Boolean): string;
var
  I: Integer;
  MaxDetails: Integer;
begin
  if Cancelled then
    Result := Format('Transfer was cancelled. Successfully transfered %d of %d files.',
      [SuccessCount, TotalCount])
  else
    Result := Format('Transfer completed with errors. Successfully transfered %d of %d files.',
      [SuccessCount, TotalCount]);

  if FailedCount > 0 then
    Result := Result + sLineBreak + Format('Failed files: %d', [FailedCount]);

  if Errors.Count > 0 then
  begin
    Result := Result + sLineBreak + 'Details:';
    MaxDetails := Errors.Count;
    if MaxDetails > 5 then
      MaxDetails := 5;
    for I := 0 to MaxDetails - 1 do
      Result := Result + sLineBreak + '- ' + Errors[I];
    if Errors.Count > MaxDetails then
      Result := Result + sLineBreak + '- ...';
  end;
end;

end.
