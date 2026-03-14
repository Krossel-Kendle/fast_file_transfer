object Form1: TForm1
  Left = 0
  Top = 0
  BorderStyle = bsSingle
  Caption = 'Fast File Transfer'
  ClientHeight = 531
  ClientWidth = 872
  Color = clBtnFace
  Font.Charset = DEFAULT_CHARSET
  Font.Color = clWindowText
  Font.Height = -12
  Font.Name = 'Segoe UI'
  Font.Style = []
  OnCreate = FormCreate
  OnDestroy = FormDestroy
  TextHeight = 15
  object lblStatus: TLabel
    Left = 16
    Top = 352
    Width = 43
    Height = 15
    Caption = 'Standby'
  end
  object lblSenderProgress: TLabel
    Left = 16
    Top = 381
    Width = 84
    Height = 15
    Caption = 'Sender progress'
  end
  object lblReceiverProgress: TLabel
    Left = 16
    Top = 440
    Width = 92
    Height = 15
    Caption = 'Receiver progress'
  end
  object pcModes: TPageControl
    Left = 16
    Top = 16
    Width = 841
    Height = 337
    ActivePage = tsSender
    TabOrder = 0
    object tsReceiver: TTabSheet
      Caption = 'Receiver'
      object lblSaveTo: TLabel
        Left = 16
        Top = 24
        Width = 47
        Height = 15
        Caption = 'Save to...'
      end
      object lblConnectionPort: TLabel
        Left = 16
        Top = 80
        Width = 87
        Height = 15
        Caption = 'Connection Port'
      end
      object edtSaveTo: TEdit
        Left = 16
        Top = 45
        Width = 697
        Height = 23
        TabOrder = 0
      end
      object btnBrowseSaveTo: TButton
        Left = 719
        Top = 44
        Width = 89
        Height = 25
        Caption = 'Browse...'
        TabOrder = 1
        OnClick = btnBrowseSaveToClick
      end
      object edtConnectionPort: TEdit
        Left = 16
        Top = 101
        Width = 121
        Height = 23
        NumbersOnly = True
        TabOrder = 2
        Text = '9000'
      end
      object btnToggleReceive: TButton
        Left = 16
        Top = 152
        Width = 185
        Height = 33
        Caption = 'Start Receive'
        TabOrder = 3
        OnClick = btnToggleReceiveClick
      end
      object chkEnableDebugLog: TCheckBox
        Left = 16
        Top = 200
        Width = 185
        Height = 17
        Caption = 'Enable Debug Log'
        TabOrder = 4
        OnClick = chkEnableDebugLogClick
      end
      object chkEnableSlowDisk: TCheckBox
        Left = 16
        Top = 223
        Width = 185
        Height = 17
        Caption = 'Enable Slow Disk'
        TabOrder = 5
        OnClick = chkEnableSlowDiskClick
      end
      object chkDisablePauseWhenThrottling: TCheckBox
        Left = 16
        Top = 246
        Width = 225
        Height = 17
        Caption = 'Disable Pause when throttling'
        TabOrder = 6
        OnClick = chkDisablePauseWhenThrottlingClick
      end
      object chkDisableHashVerify: TCheckBox
        Left = 16
        Top = 269
        Width = 185
        Height = 17
        Caption = 'Disable Hash Verify'
        TabOrder = 7
        OnClick = chkDisableHashVerifyClick
      end
    end
    object tsSender: TTabSheet
      Caption = 'Sender'
      ImageIndex = 1
      object lblReadFrom: TLabel
        Left = 16
        Top = 24
        Width = 64
        Height = 15
        Caption = 'Read from...'
      end
      object lblReceiverIP: TLabel
        Left = 16
        Top = 80
        Width = 57
        Height = 15
        Caption = 'Receiver IP'
      end
      object lblReceiverPort: TLabel
        Left = 240
        Top = 80
        Width = 69
        Height = 15
        Caption = 'Receiver Port'
      end
      object lblParallelRun: TLabel
        Left = 400
        Top = 80
        Width = 62
        Height = 15
        Caption = 'Parallel Run'
      end
      object lblParallelRunHint: TLabel
        Left = 400
        Top = 253
        Width = 408
        Height = 55
        AutoSize = False
        Caption = 
          'Hint: None = 1 worker thread (UI stays responsive). For large fi' +
          'les use Soft/Minimal. For many small files use More/Hyper. Durin' +
          'g Receiver disk/network throttling the app can auto-drop to None' +
          '.'
        WordWrap = True
      end
      object lblThrottleStatus: TLabel
        Left = 16
        Top = 191
        Width = 385
        Height = 41
        AutoSize = False
        Caption = 'Throttle Status: Standby.'
        WordWrap = True
      end
      object edtReadFrom: TEdit
        Left = 16
        Top = 45
        Width = 697
        Height = 23
        TabOrder = 0
      end
      object btnBrowseReadFrom: TButton
        Left = 719
        Top = 44
        Width = 89
        Height = 25
        Caption = 'Browse...'
        TabOrder = 1
        OnClick = btnBrowseReadFromClick
      end
      object edtReceiverIP: TEdit
        Left = 16
        Top = 101
        Width = 201
        Height = 23
        TabOrder = 2
        Text = '127.0.0.1'
      end
      object edtReceiverPort: TEdit
        Left = 240
        Top = 101
        Width = 121
        Height = 23
        NumbersOnly = True
        TabOrder = 3
        Text = '9000'
      end
      object btnStartTransfer: TButton
        Left = 16
        Top = 152
        Width = 185
        Height = 33
        Caption = 'Start Transfer'
        TabOrder = 4
        OnClick = btnStartTransferClick
      end
      object btnBreakTransfer: TButton
        Left = 216
        Top = 152
        Width = 185
        Height = 33
        Caption = 'Break transfer'
        TabOrder = 5
        Visible = False
        OnClick = btnBreakTransferClick
      end
      object rgParallelRun: TRadioGroup
        Left = 400
        Top = 101
        Width = 408
        Height = 124
        Caption = 'Parallel Run'
        ItemIndex = 3
        Items.Strings = (
          'None'
          'Minimal'
          'Soft'
          'Medium (Default)'
          'More Parallel'
          'Hyper Parallel')
        TabOrder = 6
      end
      object chkChunkLargeFiles: TCheckBox
        Left = 400
        Top = 232
        Width = 275
        Height = 17
        Caption = 'Chunk Large files (> 50 MB)'
        TabOrder = 7
      end
    end
  end
  object pbSender: TProgressBar
    Left = 16
    Top = 402
    Width = 841
    Height = 22
    TabOrder = 1
  end
  object pbReceiver: TProgressBar
    Left = 16
    Top = 461
    Width = 841
    Height = 22
    TabOrder = 2
  end
end
