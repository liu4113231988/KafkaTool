using Confluent.Kafka;
using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using Prism.Commands;
using Prism.Dialogs;
using Prism.Mvvm;
using System;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using System.Windows;
using System.Windows.Controls;
using System.Windows.Input;
using System.Windows.Threading;
using SysTimer = System.Timers.Timer;

namespace KafkaToolWpf.ViewModels
{
    public partial class MainWindowViewModel : BindableBase
    {
        private const int MaxConsumerMessageChars = 50000;
        private readonly string _connectionStorePath;
        private bool _storeUnreadable;
        private int _activeOperations;
        private bool _refreshingProfiles;
        public bool CanChangeConnection => _activeOperations == 0;

        private readonly IKafkaService _kafkaService;
        private readonly IDialogService _dialogService;
        private readonly IAppLogger _logger;

        private CancellationTokenSource _consumerCts;
        private CancellationTokenSource _clearCts;
        private SysTimer _tooltipTimer;
        private sealed record BrowseQuery(string Topic, string Group, bool ByTime, int Count, int? Partition,
            long? Start, DateTime? Date, string TimeText);
        private sealed record BrowseCursor(BrowseQuery Query, long Next);
        private BrowseCursor _browseCursor;
        private bool _isBrowsing;
        public bool IsBrowsing
        {
            get => _isBrowsing;
            private set
            {
                if (!SetProperty(ref _isBrowsing, value)) return;
                BrowseResults.IsBusy = value;
                RaisePropertyChanged(nameof(CanContinueBrowse));
            }
        }

        #region Connection

        private string _kafkaBootstrapServer = "";
        public string KafkaBootstrapServer
        {
            get => _kafkaBootstrapServer;
            set
            {
                if (!CanChangeConnection || !SetProperty(ref _kafkaBootstrapServer, value)) return;
                // A manually entered endpoint must never inherit another cluster's credentials.
                if (CurrentConnection != null && value != CurrentConnection.BootstrapServers)
                    SetProperty(ref _currentConnection, null, nameof(CurrentConnection));
                ResetClusterState();
            }
        }

        private ObservableCollection<ConnectionConfig> _connections = new();
        public ObservableCollection<ConnectionConfig> Connections
        {
            get => _connections;
            private set => SetProperty(ref _connections, value);
        }

        private ConnectionConfig _currentConnection;
        public ConnectionConfig CurrentConnection
        {
            get => _currentConnection;
            set
            {
                if (_refreshingProfiles || !CanChangeConnection || ReferenceEquals(value, _currentConnection)) return;
                if (value != null && !Connections.Contains(value)) return;
                SetProperty(ref _currentConnection, value);
                SetProperty(ref _kafkaBootstrapServer, value?.BootstrapServers ?? "", nameof(KafkaBootstrapServer));
                ResetClusterState();
            }
        }

        private string _connectionStatus;
        public string ConnectionStatus
        {
            get => _connectionStatus;
            set => SetProperty(ref _connectionStatus, value);
        }

        #endregion

        #region Producer

        private string _producerTopic;
        public string ProducerTopic
        {
            get => _producerTopic;
            set => SetProperty(ref _producerTopic, value);
        }

        private string _producerKey;
        public string ProducerKey
        {
            get => _producerKey;
            set => SetProperty(ref _producerKey, value);
        }

        private string _producerMessage;
        public string ProducerMessage
        {
            get => _producerMessage;
            set => SetProperty(ref _producerMessage, value);
        }

        private int? _producerPartition;
        public int? ProducerPartition
        {
            get => _producerPartition;
            set => SetProperty(ref _producerPartition, value);
        }

        private string _producerHeaders;
        public string ProducerHeaders
        {
            get => _producerHeaders;
            set => SetProperty(ref _producerHeaders, value);
        }

        private string _producerStatus;
        public string ProducerStatus
        {
            get => _producerStatus;
            set => SetProperty(ref _producerStatus, value);
        }

        private bool _producerMessageIsJson;
        public bool ProducerMessageIsJson
        {
            get => _producerMessageIsJson;
            set
            {
                if (SetProperty(ref _producerMessageIsJson, value))
                {
                    RaisePropertyChanged(nameof(ProducerPayloadTypeText));
                }
            }
        }

        public string ProducerPayloadTypeText => ProducerMessageIsJson ? "JSON" : "普通文本";

        #endregion

        #region Consumer

        private string _consumerTopic;
        public string ConsumerTopic
        {
            get => _consumerTopic;
            set => SetProperty(ref _consumerTopic, value);
        }

        private string _consumerGroup;
        public string ConsumerGroup
        {
            get => _consumerGroup;
            set => SetProperty(ref _consumerGroup, value);
        }

        private string _consumerMessage;
        public string ConsumerMessage
        {
            get => _consumerMessage;
            set => SetProperty(ref _consumerMessage, value);
        }

        private string _consumerTooltipMsg;
        public string ConsumerTooltipMsg
        {
            get => _consumerTooltipMsg;
            set => SetProperty(ref _consumerTooltipMsg, value);
        }

        private string _consumerErrorMessage;
        public string ConsumerErrorMessage
        {
            get => _consumerErrorMessage;
            set => SetProperty(ref _consumerErrorMessage, value);
        }

        private bool _isConsumerReadonly;
        public bool IsConsumerReadonly
        {
            get => _isConsumerReadonly;
            set => SetProperty(ref _isConsumerReadonly, value);
        }

        private bool _isConsuming;
        public bool IsConsuming
        {
            get => _isConsuming;
            set => SetProperty(ref _isConsuming, value);
        }

        #endregion

        #region Topics

        private ObservableCollection<TopicInfo> _topicList = new();
        public ObservableCollection<TopicInfo> TopicList
        {
            get => _topicList;
            set => SetProperty(ref _topicList, value);
        }

        private TopicInfo _selectedTopic;
        public TopicInfo SelectedTopic
        {
            get => _selectedTopic;
            set
            {
                if (!SetProperty(ref _selectedTopic, value)) return;
                ClearTopicDetail();
            }
        }

        private string _topicFilter;
        public string TopicFilter
        {
            get => _topicFilter;
            set
            {
                SetProperty(ref _topicFilter, value);
                FilterTopicList();
            }
        }

        public ObservableCollection<TopicInfo> FilteredTopicList { get; set; } = new();

        private bool _isTopicLoading;
        public bool IsTopicLoading
        {
            get => _isTopicLoading;
            set => SetProperty(ref _isTopicLoading, value);
        }

        private string _topicStatus;
        public string TopicStatus
        {
            get => _topicStatus;
            set => SetProperty(ref _topicStatus, value);
        }

        // Topic detail
        private TopicInfo _topicDetail;
        public TopicInfo TopicDetail
        {
            get => _topicDetail;
            set => SetProperty(ref _topicDetail, value);
        }

        private PartitionInfo _selectedPartition;
        public PartitionInfo SelectedPartition
        {
            get => _selectedPartition;
            set => SetProperty(ref _selectedPartition, value);
        }

        private string _topicConfigEntries;
        public string TopicConfigEntries
        {
            get => _topicConfigEntries;
            set => SetProperty(ref _topicConfigEntries, value);
        }

        private int _topicTargetPartitionCount;
        public int TopicTargetPartitionCount
        {
            get => _topicTargetPartitionCount;
            set => SetProperty(ref _topicTargetPartitionCount, value);
        }

        private int _selectedTabIndex;
        public int SelectedTabIndex
        {
            get => _selectedTabIndex;
            set => SetProperty(ref _selectedTabIndex, value);
        }

        #endregion

        #region Consumer Groups

        private ObservableCollection<ConsumerGroupInfo> _consumerGroups = new();
        public ObservableCollection<ConsumerGroupInfo> ConsumerGroups
        {
            get => _consumerGroups;
            set => SetProperty(ref _consumerGroups, value);
        }

        private ConsumerGroupInfo _selectedConsumerGroup;
        public ConsumerGroupInfo SelectedConsumerGroup
        {
            get => _selectedConsumerGroup;
            set
            {
                if (!SetProperty(ref _selectedConsumerGroup, value)) return;
                ConsumerGroupDetails.Clear();
                LagSummary = "Lag：—";
                ConsumerGroupStatus = "";
            }
        }

        private ObservableCollection<ConsumerGroupDetail> _consumerGroupDetails = new();
        public ObservableCollection<ConsumerGroupDetail> ConsumerGroupDetails
        {
            get => _consumerGroupDetails;
            set => SetProperty(ref _consumerGroupDetails, value);
        }

        private string _consumerGroupStatus;
        public string ConsumerGroupStatus
        {
            get => _consumerGroupStatus;
            set => SetProperty(ref _consumerGroupStatus, value);
        }

        private string _lagSummary = "Lag：—";
        public string LagSummary
        {
            get => _lagSummary;
            private set => SetProperty(ref _lagSummary, value);
        }

        private bool _resetInProgress;

        private string _resetOffsetStrategy = "earliest";
        public string ResetOffsetStrategy
        {
            get => _resetOffsetStrategy;
            set => SetProperty(ref _resetOffsetStrategy, value);
        }

        // Keep invalid text until validation; a failed WPF numeric conversion would
        // otherwise leave a previously valid offset in the command parameter.
        private string _resetOffsetValueText;
        public string ResetOffsetValueText
        {
            get => _resetOffsetValueText;
            set { if (SetProperty(ref _resetOffsetValueText, value)) RaisePropertyChanged(nameof(ResetOffsetValue)); }
        }
        public long? ResetOffsetValue
        {
            get => string.IsNullOrWhiteSpace(ResetOffsetValueText) ? null : long.TryParse(ResetOffsetValueText, out var n) ? n : -1;
            set => ResetOffsetValueText = value?.ToString();
        }

        private DateTime _resetOffsetTimestamp = DateTime.Now.AddHours(-1);
        public DateTime ResetOffsetTimestamp
        {
            get => _resetOffsetTimestamp;
            set => SetProperty(ref _resetOffsetTimestamp, value);
        }

        private string _resetOffsetTimeText = DateTime.Now.AddHours(-1).ToString("HH:mm:ss");
        public string ResetOffsetTimeText
        {
            get => _resetOffsetTimeText;
            set => SetProperty(ref _resetOffsetTimeText, value);
        }

        #endregion

        #region Cluster

        private ClusterInfo _clusterInfo;
        public ClusterInfo ClusterInfo
        {
            get => _clusterInfo;
            set => SetProperty(ref _clusterInfo, value);
        }

        private string _clusterStatus;
        public string ClusterStatus
        {
            get => _clusterStatus;
            set => SetProperty(ref _clusterStatus, value);
        }

        #endregion

        #region Message Browser

        public BrowseResultsViewModel BrowseResults { get; }
        public bool CanContinueBrowse => !IsBrowsing && _browseCursor?.Query == CurrentBrowseQuery();

        private void SetBrowseCursor(BrowseCursor cursor)
        {
            _browseCursor = cursor;
            RaisePropertyChanged(nameof(CanContinueBrowse));
        }

        private string _browseTopic;
        public string BrowseTopic
        {
            get => _browseTopic;
            set { if (SetProperty(ref _browseTopic, value)) RaisePropertyChanged(nameof(CanContinueBrowse)); }
        }

        private string _browsePartitionText;
        public string BrowsePartitionText
        {
            get => _browsePartitionText;
            set
            {
                if (!SetProperty(ref _browsePartitionText, value)) return;
                RaisePropertyChanged(nameof(BrowsePartition));
                RaisePropertyChanged(nameof(CanContinueBrowse));
            }
        }
        public int? BrowsePartition
        {
            get => string.IsNullOrWhiteSpace(BrowsePartitionText) ? null : int.TryParse(BrowsePartitionText, out var n) ? n : -1;
            set => BrowsePartitionText = value?.ToString();
        }

        private string _browseOffsetText;
        public string BrowseOffsetText
        {
            get => _browseOffsetText;
            set
            {
                if (!SetProperty(ref _browseOffsetText, value)) return;
                RaisePropertyChanged(nameof(BrowseOffset));
                RaisePropertyChanged(nameof(CanContinueBrowse));
            }
        }
        public long? BrowseOffset
        {
            get => string.IsNullOrWhiteSpace(BrowseOffsetText) ? null : long.TryParse(BrowseOffsetText, out var n) ? n : -1;
            set => BrowseOffsetText = value?.ToString();
        }

        private string _browseCountText = "10";
        public string BrowseCountText
        {
            get => _browseCountText;
            set
            {
                if (!SetProperty(ref _browseCountText, value)) return;
                RaisePropertyChanged(nameof(BrowseCount));
                RaisePropertyChanged(nameof(CanContinueBrowse));
            }
        }
        public int BrowseCount
        {
            get => int.TryParse(BrowseCountText, out var n) ? n : -1;
            set => BrowseCountText = value.ToString();
        }

        private DateTime? _browseTimestamp = DateTime.Now.AddHours(-1);
        public DateTime? BrowseTimestamp
        {
            get => _browseTimestamp;
            set => SetProperty(ref _browseTimestamp, value);
        }

        private bool _browseByTimestamp;
        public bool BrowseByTimestamp
        {
            get => _browseByTimestamp;
            set { if (SetProperty(ref _browseByTimestamp, value)) RaisePropertyChanged(nameof(CanContinueBrowse)); }
        }

        private string _browseGroupId;
        public string BrowseGroupId
        {
            get => _browseGroupId;
            set { if (SetProperty(ref _browseGroupId, value)) RaisePropertyChanged(nameof(CanContinueBrowse)); }
        }

        private string _browseTimeText = DateTime.Now.AddHours(-1).ToString("HH:mm:ss");
        public string BrowseTimeText
        {
            get => _browseTimeText;
            set => SetProperty(ref _browseTimeText, value);
        }

        public IReadOnlyList<string> ResetOffsetStrategies { get; } = new[]
        {
            "earliest",
            "latest",
            "specific",
            "timestamp"
        };

        public IReadOnlyList<KeyValuePair<string, string>> ResetOffsetStrategyOptions { get; } = new[]
        {
            new KeyValuePair<string, string>("earliest", "重置到最早可用偏移"),
            new KeyValuePair<string, string>("latest", "重置到最新偏移"),
            new KeyValuePair<string, string>("specific", "重置到指定偏移"),
            new KeyValuePair<string, string>("timestamp", "重置到指定时间")
        };

        #endregion

        #region Commands

        public ICommand SendMessageCommand { get; }
        public ICommand FormatProducerJsonCommand { get; }
        public ICommand ValidateProducerPayloadCommand { get; }
        public ICommand SubscribeMessageCommand { get; }
        public ICommand CancelSubscribeCommand { get; }
        public ICommand WindowClosingCommand { get; }
        public ICommand AcquireTopicListCommand { get; }
        public ICommand RefreshTopicListCommand { get; }
        public ICommand CreateTopicCommand { get; }
        public ICommand DeleteTopicCommand { get; }
        public ICommand ViewTopicDetailCommand { get; }
        public ICommand SaveTopicConfigsCommand { get; }
        public ICommand ExpandTopicPartitionsCommand { get; }
        public ICommand RefreshConsumerGroupsCommand { get; }
        public ICommand ViewConsumerGroupDetailCommand { get; }
        public ICommand DeleteConsumerGroupCommand { get; }
        public ICommand ResetConsumerGroupOffsetCommand { get; }
        public ICommand RefreshClusterInfoCommand { get; }
        public ICommand BrowseMessagesCommand { get; }
        public ICommand ContinueBrowseMessagesCommand { get; }
        public ICommand TestConnectionCommand { get; }
        public ICommand ManageConnectionsCommand { get; }
        public ICommand SelectConnectionCommand { get; }

        #endregion

        public MainWindowViewModel(IKafkaService kafkaService, IDialogService dialogService, IAppLogger logger)
            : this(kafkaService, dialogService, logger, ConnectionStore.LocalPath) { }

        internal MainWindowViewModel(IKafkaService kafkaService, IDialogService dialogService, IAppLogger logger,
            string connectionStorePath, Action<string> copyText = null)
        {
            _connectionStorePath = connectionStorePath;
            _kafkaService = kafkaService;
            _dialogService = dialogService;
            _logger = logger;
            BrowseResults = new BrowseResultsViewModel(LoadProducerDraft, copyText ?? new Action<string>(Clipboard.SetText));

            _consumerCts = new CancellationTokenSource();
            _clearCts = new CancellationTokenSource();
            IsConsumerReadonly = false;
            IsConsuming = false;

            LoadConnectionsFromDisk();

            // Init commands
            SendMessageCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(SendMessageAsync));
            FormatProducerJsonCommand = new DelegateCommand(FormatProducerJson);
            ValidateProducerPayloadCommand = new DelegateCommand(ValidateProducerPayloadFromUi);
            SubscribeMessageCommand = new AsyncDelegateCommand<TextBox>(tb => RunOnConnectionAsync(() => SubscribeMessageAsync(tb)));
            CancelSubscribeCommand = new DelegateCommand(CancelSubscribe);
            WindowClosingCommand = new DelegateCommand(WindowClosing);
            AcquireTopicListCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(AcquireTopicListAsync));
            RefreshTopicListCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(RefreshTopicListAsync));
            CreateTopicCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(CreateTopicAsync));
            DeleteTopicCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(DeleteTopicAsync));
            ViewTopicDetailCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(ViewTopicDetailAsync));
            SaveTopicConfigsCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(SaveTopicConfigsAsync));
            ExpandTopicPartitionsCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(ExpandTopicPartitionsAsync));
            RefreshConsumerGroupsCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(RefreshConsumerGroupsAsync));
            ViewConsumerGroupDetailCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(ViewConsumerGroupDetailAsync));
            DeleteConsumerGroupCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(DeleteConsumerGroupAsync));
            ResetConsumerGroupOffsetCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(ResetConsumerGroupOffsetAsync));
            RefreshClusterInfoCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(RefreshClusterInfoAsync));
            BrowseMessagesCommand = new AsyncDelegateCommand(() => BrowseOnConnectionAsync(false));
            ContinueBrowseMessagesCommand = new AsyncDelegateCommand(() => BrowseOnConnectionAsync(true));
            TestConnectionCommand = new AsyncDelegateCommand(() => RunOnConnectionAsync(TestConnectionAsync));
            ManageConnectionsCommand = new AsyncDelegateCommand(ManageConnectionsAsync);
            SelectConnectionCommand = new DelegateCommand<ConnectionConfig>(profile => CurrentConnection = profile);

            // Tooltip timer
            _tooltipTimer = new SysTimer(5000);
            _tooltipTimer.Elapsed += (s, e) => ConsumerTooltipMsg = "";

            _logger.Info($"主界面已初始化，当前连接数: {Connections.Count}。");
        }

        #region Connection Management

        // Freeze the target for the whole operation, including asynchronous callbacks
        // and subscription shutdown. Independent commands may still run concurrently.
        private async Task RunOnConnectionAsync(Func<Task> operation)
        {
            if (string.IsNullOrWhiteSpace(KafkaBootstrapServer))
            {
                ConnectionStatus = "请先选择连接或输入 Broker 地址。";
                return;
            }

            _activeOperations++;
            RaisePropertyChanged(nameof(CanChangeConnection));
            try { await operation(); }
            finally
            {
                _activeOperations--;
                RaisePropertyChanged(nameof(CanChangeConnection));
            }
        }

        private void ClearTopicDetail()
        {
            TopicDetail = null;
            SelectedPartition = null;
            TopicConfigEntries = "";
            TopicTargetPartitionCount = 0;
        }

        private void ResetClusterState()
        {
            SelectedTopic = null;
            ClearTopicDetail();
            TopicList.Clear();
            FilteredTopicList.Clear();
            TopicStatus = "";
            SelectedConsumerGroup = null;
            ConsumerGroups.Clear();
            ConsumerGroupDetails.Clear();
            ConsumerGroupStatus = "";
            LagSummary = "Lag：—";
            ClusterInfo = null;
            ClusterStatus = "";
            SetBrowseCursor(null);
            BrowseOffset = null;
            BrowseResults.ClearPage(clearFilter: true);
            BrowseResults.Status = BrowseResultsViewModel.IdleStatus;
            ConsumerMessage = ConsumerErrorMessage = ConsumerTooltipMsg = ProducerStatus = "";
            ConnectionStatus = CurrentConnection != null ? $"已选择 {CurrentConnection.Name}，尚未测试连接。"
                : string.IsNullOrWhiteSpace(KafkaBootstrapServer) ? "请选择连接或输入 Broker 地址。"
                : "临时 Broker 地址，不使用已保存连接的认证信息，尚未测试连接。";
        }

        private void LoadConnectionsFromDisk()
        {
            try
            {
                var loaded = ConnectionStore.ReadLocal(_connectionStorePath, out var repairedNames);
                Connections = new ObservableCollection<ConnectionConfig>(loaded);
                CurrentConnection = Connections.FirstOrDefault();
                if (CurrentConnection == null) ConnectionStatus = "请添加连接或输入 Broker 地址。";
                if (repairedNames) ConnectionStatus = "旧配置含重名连接，已临时追加序号。请核对各连接后保存，原文件尚未修改。";
            }
            catch (Exception ex) when (ex is FileNotFoundException or DirectoryNotFoundException)
            {
                Connections.Add(new ConnectionConfig { Name = "本地 Kafka", BootstrapServers = "localhost:9092" });
                CurrentConnection = Connections[0];
            }
            catch (Exception ex) when (ex is JsonException or InvalidDataException or IOException or UnauthorizedAccessException)
            {
                _storeUnreadable = true;
                var reason = ex is InvalidDataException ? ex.Message : "连接配置加载失败。";
                ConnectionStatus = reason + "为防止覆盖原文件，请先备份并修复 connections.json 后重启。";
                _logger.Warn("连接配置加载失败: " + ex.GetType().Name);
            }
        }

        private void CommitConnections(IReadOnlyList<ConnectionConfig> profiles, int activeIndex)
        {
            if (!CanChangeConnection) throw new InvalidOperationException("请等待当前操作结束或先停止订阅。");
            if (_storeUnreadable) throw new InvalidOperationException("请先备份并修复原配置文件，再重启应用。");

            var next = new ObservableCollection<ConnectionConfig>(profiles.Select(p => p.Copy()));
            ConnectionStore.Write(_connectionStorePath, next, activeIndex);
            var active = activeIndex < 0 ? null : next[activeIndex];
            var changed = active == null ? CurrentConnection != null : !active.HasSameSettings(CurrentConnection);
            _refreshingProfiles = true;
            try
            {
                Connections = next;
                SetProperty(ref _currentConnection, active, nameof(CurrentConnection));
                if (active != null || next.Count == 0)
                    SetProperty(ref _kafkaBootstrapServer, active?.BootstrapServers ?? "", nameof(KafkaBootstrapServer));
            }
            finally { _refreshingProfiles = false; }
            if (changed || next.Count == 0) ResetClusterState();
        }

        private async Task ManageConnectionsAsync()
        {
            if (!CanChangeConnection) return;
            var param = new DialogParameters
            {
                { "connections", Connections },
                { "activeIndex", Connections.IndexOf(CurrentConnection) },
                { "commit", new Action<IReadOnlyList<ConnectionConfig>, int>(CommitConnections) }
            };

            // Save happens inside the dialog; closing or using the title bar never replays stale profiles.
            await _dialogService.ShowDialogAsync("ConnectionConfigDialogWindow", param);
        }

        private async Task TestConnectionAsync()
        {
            ConnectionStatus = "正在测试连接...";
            try
            {
                var isConnected = await _kafkaService.TestConnectionAsync(KafkaBootstrapServer, cfg =>
                {
                    ApplySaslConfig(cfg);
                });

                ConnectionStatus = isConnected
                    ? $"✓ 连接成功 - {KafkaBootstrapServer}"
                    : $"✗ 连接失败 - {KafkaBootstrapServer}";
                _logger.Info($"连接测试完成: {KafkaBootstrapServer}, 结果: {isConnected}。");
            }
            catch (Exception ex)
            {
                ConnectionStatus = $"✗ 连接失败: {ex.Message}";
                _logger.Error($"连接测试失败: {KafkaBootstrapServer}。", ex);
            }
        }

        private void ApplySaslConfig(ClientConfig config)
        {
            var profile = CurrentConnection;
            if (profile == null) return;
            if (profile.UseSasl)
            {
                config.SecurityProtocol = profile.UseSsl ? SecurityProtocol.SaslSsl : SecurityProtocol.SaslPlaintext;
                config.SaslMechanism = profile.SaslMechanism switch
                {
                    "PLAIN" => SaslMechanism.Plain,
                    "SCRAM-SHA-256" => SaslMechanism.ScramSha256,
                    "SCRAM-SHA-512" => SaslMechanism.ScramSha512,
                    "GSSAPI" => SaslMechanism.Gssapi,
                    _ => throw new InvalidOperationException("不支持的 SASL 机制。")
                };
                config.SaslUsername = profile.SaslUsername;
                config.SaslPassword = profile.SaslPassword;
            }
            else if (profile.UseSsl) config.SecurityProtocol = SecurityProtocol.Ssl;

            if (!profile.UseSsl) return;
            if (!string.IsNullOrWhiteSpace(profile.SslCaLocation)) config.SslCaLocation = profile.SslCaLocation;
            if (!string.IsNullOrWhiteSpace(profile.SslCertificateLocation)) config.SslCertificateLocation = profile.SslCertificateLocation;
            if (!string.IsNullOrWhiteSpace(profile.SslKeyLocation)) config.SslKeyLocation = profile.SslKeyLocation;
            if (config is AdminClientConfig && profile.SslSkipVerify)
                config.SslEndpointIdentificationAlgorithm = SslEndpointIdentificationAlgorithm.None;
        }

        #endregion

        #region Producer

        private async Task SendMessageAsync()
        {
            if (string.IsNullOrWhiteSpace(ProducerTopic) || string.IsNullOrWhiteSpace(ProducerMessage))
            {
                ProducerStatus = "请输入 Topic 和消息内容";
                _logger.Warn("发送消息前缺少 Topic 或消息内容。");
                return;
            }

            try
            {
                ProducerStatus = "正在发送...";

                ValidateProducerPayload();
                var headers = ParseProducerHeaders();

                await _kafkaService.SendMessageAsync(
                    KafkaBootstrapServer,
                    ProducerTopic,
                    ProducerKey,
                    ProducerMessage,
                    ProducerPartition,
                    headers,
                    cfg => ApplySaslConfig(cfg)
                );

                ProducerStatus = $"✓ 消息发送成功 - {DateTime.Now:HH:mm:ss}";
                _logger.Info($"消息发送成功: topic={ProducerTopic}, partition={(ProducerPartition?.ToString() ?? "auto")}。");
            }
            catch (Exception ex)
            {
                ProducerStatus = $"✗ 发送失败: {ex.Message}";
                _logger.Error($"消息发送失败: topic={ProducerTopic}。", ex);
                MessageBox.Show(ex.Message, "发送失败", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }

        #endregion

        #region Consumer

        private async Task SubscribeMessageAsync(TextBox tb)
        {
            if (string.IsNullOrWhiteSpace(ConsumerTopic) || string.IsNullOrWhiteSpace(ConsumerGroup))
            {
                ConsumerTooltipMsg = "请输入 Consumer Topic 和 Group";
                _logger.Warn("订阅消息前缺少 Topic 或 Group。");
                return;
            }

            _consumerCts.Dispose();
            _consumerCts = new CancellationTokenSource();
            var token = _consumerCts.Token;
            IsConsumerReadonly = true;
            IsConsuming = true;
            ConsumerMessage = "";
            ConsumerErrorMessage = "";

            await Task.Run(() =>
            {
                try
                {
                    var config = new ConsumerConfig
                    {
                        GroupId = ConsumerGroup,
                        BootstrapServers = KafkaBootstrapServer,
                        AutoOffsetReset = AutoOffsetReset.Earliest,
                        EnableAutoCommit = true,
                    };

                    ApplySaslConfig(config);

                    using var consumer = new ConsumerBuilder<string, string>(config).Build();
                    consumer.Subscribe(ConsumerTopic);
                    _logger.Info($"开始订阅 Topic: {ConsumerTopic}, Group: {ConsumerGroup}。");

                    int _uiUpdateCounter = 0;
                    while (!token.IsCancellationRequested)
                    {
                        try
                        {
                            var cr = consumer.Consume(token);
                            var msg = $"[{cr.TopicPartitionOffset}] [{cr.Message.Timestamp.UtcDateTime:HH:mm:ss.fff}] " +
                                 $"Key={cr.Message.Key ?? "(null)"} Value={cr.Message.Value}";

                            // Use BeginInvoke with lower priority to avoid blocking the UI thread
                            Application.Current.Dispatcher.BeginInvoke(DispatcherPriority.Background, new Action(() =>
                            {
                                if (token.IsCancellationRequested || !IsConsuming) return;
                                AppendConsumerMessage(msg);
                                // throttle frequent ScrollToEnd calls to reduce UI work
                                _uiUpdateCounter++;
                                if ((_uiUpdateCounter % 5) == 0)
                                    tb?.ScrollToEnd();
                                ConsumerTooltipMsg = $"已消费: {cr.TopicPartitionOffset}";
                            }));

                            ClearTooltipAfterDelay(5000);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                        catch (ConsumeException e)
                        {
                            _logger.Warn($"消费出现可恢复异常: {e.Error.Reason}。");
                            Application.Current.Dispatcher.BeginInvoke(() =>
                            {
                                if (token.IsCancellationRequested || !IsConsuming) return;
                                ConsumerTooltipMsg = $"消费错误: {e.Error.Reason}";
                            });
                            ClearTooltipAfterDelay(5000);
                        }
                    }

                    consumer.Close();
                }
                catch (Exception ex)
                {
                    Application.Current.Dispatcher.Invoke(() =>
                    {
                        IsConsumerReadonly = false;
                        IsConsuming = false;
                        ConsumerErrorMessage = $"消费异常: {ex.Message}";
                        _logger.Error($"消费失败: topic={ConsumerTopic}, group={ConsumerGroup}。", ex);
                        MessageBox.Show(
                            $"消费异常: {ex.Message}\n请检查 Topic、消费者组、网络连接和认证配置。",
                            "消费失败",
                            MessageBoxButton.OK,
                            MessageBoxImage.Error);
                    });
                }
                finally
                {
                    Application.Current.Dispatcher.Invoke(() =>
                    {
                        IsConsumerReadonly = false;
                        IsConsuming = false;
                    });

                }
            });
        }

        private void CancelSubscribe()
        {
            _consumerCts.Cancel();
            ConsumerMessage = "";
            ConsumerErrorMessage = "";
            ConsumerTooltipMsg = "已取消订阅";
            ClearTooltipAfterDelay(5000);
            _logger.Info($"已取消订阅 Topic: {ConsumerTopic}, Group: {ConsumerGroup}。");
        }

        private void AppendConsumerMessage(string message)
        {
            var next = string.IsNullOrEmpty(ConsumerMessage)
                ? message + "\r\n"
                : ConsumerMessage + message + "\r\n";

            if (next.Length > MaxConsumerMessageChars)
            {
                next = next[^MaxConsumerMessageChars..];
                var firstLineBreak = next.IndexOf('\n');
                if (firstLineBreak >= 0 && firstLineBreak < next.Length - 1)
                {
                    next = next[(firstLineBreak + 1)..];
                }
            }

            ConsumerMessage = next;
        }

        private async void ClearTooltipAfterDelay(int delayMs)
        {
            _clearCts.Cancel();
            _clearCts = new CancellationTokenSource();
            var token = _clearCts.Token;
            try
            {
                await Task.Delay(delayMs, token);
                if (!token.IsCancellationRequested)
                    Application.Current.Dispatcher.Invoke(() => ConsumerTooltipMsg = "");
            }
            catch (TaskCanceledException)
            {
                // cancelled - nothing to do
            }
        }

        #endregion

        #region Topic Management

        private async Task AcquireTopicListAsync()
        {
            try
            {
                var topics = await _kafkaService.GetTopicListAsync(KafkaBootstrapServer, cfg => ApplySaslConfig(cfg));

                string topicNames = JsonSerializer.Serialize(topics.Select(t => new Topic(t.TopicName)).ToList());
                var param = new DialogParameters { { "TopicList", topicNames } };
                _dialogService.ShowDialog("TopicListDialogWindow", param);
            }
            catch (Exception ex)
            {
                _logger.Error("获取 Topic 列表弹窗数据失败。", ex);
                MessageBox.Show($"获取Topic列表失败: {ex.Message}", "错误", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }

        private async Task RefreshTopicListAsync()
        {
            IsTopicLoading = true;
            TopicStatus = "正在加载Topic列表...";
            try
            {
                var topics = await _kafkaService.GetTopicListAsync(KafkaBootstrapServer, cfg => ApplySaslConfig(cfg));
                TopicList.Clear();
                foreach (var t in topics)
                    TopicList.Add(t);

                FilterTopicList();
                TopicStatus = $"✓ 已加载 {topics.Count} 个Topic";
                _logger.Info($"Topic 列表刷新完成，数量: {topics.Count}。");
            }
            catch (Exception ex)
            {
                TopicStatus = $"✗ 加载失败: {ex.Message}";
                _logger.Error("刷新 Topic 列表失败。", ex);
            }
            finally
            {
                IsTopicLoading = false;
            }
        }

        private void FilterTopicList()
        {
            FilteredTopicList.Clear();
            var filtered = string.IsNullOrWhiteSpace(TopicFilter)
                ? TopicList
                : new ObservableCollection<TopicInfo>(
                    TopicList.Where(t => t.TopicName.Contains(TopicFilter, StringComparison.OrdinalIgnoreCase)));

            foreach (var t in filtered)
                FilteredTopicList.Add(t);
        }

        private async Task CreateTopicAsync()
        {
            var result = await _dialogService.ShowDialogAsync("CreateTopicDialogWindow");

            if (result.Result == ButtonResult.None)
            {
                var action = result.Parameters.GetValue<string>("action");
                if (action == "create")
                {
                    var topicName = result.Parameters.GetValue<string>("topicName");
                    var partitions = result.Parameters.GetValue<int>("partitions");
                    var replicationFactor = result.Parameters.GetValue<short>("replicationFactor");
                    var configs = result.Parameters.GetValue<Dictionary<string, string>>("configs");

                    try
                    {
                        await _kafkaService.CreateTopicAsync(
                            KafkaBootstrapServer, topicName, partitions, replicationFactor, configs,
                            cfg => ApplySaslConfig(cfg));

                        TopicStatus = $"✓ Topic '{topicName}' 创建成功";
                        _logger.Info($"Topic 创建成功: {topicName}, partitions={partitions}, replicationFactor={replicationFactor}。");

                        // Auto refresh
                        await RefreshTopicListAsync();
                    }
                    catch (Exception ex)
                    {
                        TopicStatus = $"✗ 创建失败: {ex.Message}";
                        _logger.Error($"创建 Topic 失败: {topicName}。", ex);
                        MessageBox.Show($"创建Topic失败: {ex.Message}", "错误", MessageBoxButton.OK, MessageBoxImage.Error);
                    }
                }
            }
        }

        private async Task DeleteTopicAsync()
        {
            if (SelectedTopic == null) return;

            var result = MessageBox.Show($"确定要删除Topic '{SelectedTopic.TopicName}' 吗？\n此操作不可恢复！",
                "确认删除", MessageBoxButton.YesNo, MessageBoxImage.Warning);

            if (result == MessageBoxResult.Yes)
            {
                try
                {
                    await _kafkaService.DeleteTopicAsync(KafkaBootstrapServer, SelectedTopic.TopicName, cfg => ApplySaslConfig(cfg));
                    TopicStatus = $"✓ Topic '{SelectedTopic.TopicName}' 已删除";
                    _logger.Info($"Topic 已删除: {SelectedTopic.TopicName}。");
                    await RefreshTopicListAsync();
                }
                catch (Exception ex)
                {
                    TopicStatus = $"✗ 删除失败: {ex.Message}";
                    _logger.Error($"删除 Topic 失败: {SelectedTopic.TopicName}。", ex);
                    MessageBox.Show($"删除Topic失败: {ex.Message}", "错误", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
        }

        private async Task ViewTopicDetailAsync()
        {
            if (SelectedTopic == null) return;

            var selected = SelectedTopic;
            TopicStatus = $"正在加载 Topic '{selected.TopicName}' 的详情...";
            try
            {
                var detail = await _kafkaService.GetTopicDetailAsync(
                    KafkaBootstrapServer, selected.TopicName, cfg => ApplySaslConfig(cfg));
                if (selected != SelectedTopic) return;
                TopicDetail = detail;

                if (TopicDetail.Partitions.Count > 0)
                    SelectedPartition = TopicDetail.Partitions[0];
                TopicConfigEntries = string.Join(Environment.NewLine,
                    TopicDetail.Configs.OrderBy(c => c.Key).Select(c => $"{c.Key}={c.Value}"));
                TopicTargetPartitionCount = TopicDetail.PartitionCount;
                TopicStatus = $"✓ 已加载 Topic '{TopicDetail.TopicName}' 的详情";
                _logger.Info($"Topic 详情加载成功: {TopicDetail.TopicName}。");
            }
            catch (Exception ex)
            {
                if (selected != SelectedTopic) return;
                ClearTopicDetail();
                TopicStatus = $"✗ 获取详情失败: {ex.Message}";
                _logger.Error($"加载 Topic 详情失败: {SelectedTopic?.TopicName}。", ex);
            }
        }

        private void FormatProducerJson()
        {
            try
            {
                using var doc = JsonDocument.Parse(ProducerMessage);
                ProducerMessage = JsonSerializer.Serialize(doc.RootElement, new JsonSerializerOptions
                {
                    WriteIndented = true
                });
                ProducerMessageIsJson = true;
                ProducerStatus = "✓ JSON 已格式化";
                _logger.Info("生产消息 JSON 已格式化。");
            }
            catch (Exception ex)
            {
                ProducerStatus = $"✗ JSON 格式化失败: {ex.Message}";
                _logger.Warn($"生产消息 JSON 格式化失败: {ex.Message}");
            }
        }

        private void ValidateProducerPayload()
        {
            if (string.IsNullOrWhiteSpace(ProducerMessage))
            {
                throw new Exception("消息内容不能为空。");
            }

            ProducerMessageIsJson = false;
            var trimmed = ProducerMessage.Trim();
            if (trimmed.StartsWith("{") || trimmed.StartsWith("["))
            {
                using var _ = JsonDocument.Parse(trimmed);
                ProducerMessageIsJson = true;
            }

            _ = ParseProducerHeaders();
            ProducerStatus = ProducerMessageIsJson ? "✓ JSON 与 Headers 校验通过" : "✓ 消息与 Headers 校验通过";
        }

        private void ValidateProducerPayloadFromUi()
        {
            try
            {
                ValidateProducerPayload();
            }
            catch (Exception ex)
            {
                ProducerStatus = $"✗ 校验失败: {ex.Message}";
                _logger.Warn($"生产消息校验失败: {ex.Message}");
                MessageBox.Show($"消息校验失败: {ex.Message}", "校验失败", MessageBoxButton.OK, MessageBoxImage.Warning);
            }
        }

        private Dictionary<string, string> ParseProducerHeaders()
        {
            Dictionary<string, string> headers = null;
            if (!string.IsNullOrWhiteSpace(ProducerHeaders))
            {
                headers = new Dictionary<string, string>();
                foreach (var rawLine in ProducerHeaders.Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
                {
                    var line = rawLine.Trim();
                    var parts = line.Split('=', 2);
                    if (parts.Length != 2 || string.IsNullOrWhiteSpace(parts[0]))
                    {
                        throw new Exception($"Headers 格式无效: {line}");
                    }
                    if (!headers.TryAdd(parts[0].Trim(), parts[1].Trim()))
                        throw new ArgumentException("文本模板不支持重复的 Header 名称。");
                }
            }

            return headers;
        }

        private async Task SaveTopicConfigsAsync()
        {
            if (TopicDetail == null)
            {
                MessageBox.Show("请先加载 Topic 详情。", "提示", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            try
            {
                var configs = ParseConfigEntries(TopicConfigEntries);
                await _kafkaService.UpdateTopicConfigsAsync(
                    KafkaBootstrapServer,
                    TopicDetail.TopicName,
                    configs,
                    cfg => ApplySaslConfig(cfg));

                TopicStatus = $"✓ Topic '{TopicDetail.TopicName}' 配置已更新";
                _logger.Info($"Topic 配置已更新: {TopicDetail.TopicName}, configCount={configs.Count}。");
                await ViewTopicDetailAsync();
            }
            catch (Exception ex)
            {
                TopicStatus = $"✗ 配置更新失败: {ex.Message}";
                _logger.Error($"更新 Topic 配置失败: {TopicDetail?.TopicName}。", ex);
                MessageBox.Show($"更新 Topic 配置失败: {ex.Message}", "错误", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }

        private async Task ExpandTopicPartitionsAsync()
        {
            if (TopicDetail == null)
            {
                MessageBox.Show("请先加载 Topic 详情。", "提示", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            if (TopicTargetPartitionCount <= TopicDetail.PartitionCount)
            {
                MessageBox.Show(
                    $"目标分区数必须大于当前分区数 {TopicDetail.PartitionCount}。",
                    "提示",
                    MessageBoxButton.OK,
                    MessageBoxImage.Information);
                return;
            }

            var result = MessageBox.Show(
                $"确定将 Topic '{TopicDetail.TopicName}' 的分区数扩容到 {TopicTargetPartitionCount} 吗？",
                "确认扩容",
                MessageBoxButton.YesNo,
                MessageBoxImage.Question);

            if (result != MessageBoxResult.Yes)
            {
                return;
            }

            try
            {
                await _kafkaService.IncreaseTopicPartitionsAsync(
                    KafkaBootstrapServer,
                    TopicDetail.TopicName,
                    TopicTargetPartitionCount,
                    cfg => ApplySaslConfig(cfg));

                TopicStatus = $"✓ Topic '{TopicDetail.TopicName}' 已扩容到 {TopicTargetPartitionCount} 个分区";
                _logger.Info($"Topic 已扩容: {TopicDetail.TopicName}, targetPartitions={TopicTargetPartitionCount}。");
                await RefreshTopicListAsync();
                await ViewTopicDetailAsync();
            }
            catch (Exception ex)
            {
                TopicStatus = $"✗ 分区扩容失败: {ex.Message}";
                _logger.Error($"扩容 Topic 分区失败: {TopicDetail?.TopicName}。", ex);
                MessageBox.Show($"扩容 Topic 分区失败: {ex.Message}", "错误", MessageBoxButton.OK, MessageBoxImage.Error);
            }
        }

        private static Dictionary<string, string> ParseConfigEntries(string configEntries)
        {
            var configDict = new Dictionary<string, string>();
            if (string.IsNullOrWhiteSpace(configEntries))
            {
                return configDict;
            }

            foreach (var rawLine in configEntries.Split(new[] { '\r', '\n' }, StringSplitOptions.RemoveEmptyEntries))
            {
                var line = rawLine.Trim();
                if (string.IsNullOrWhiteSpace(line))
                {
                    continue;
                }

                var parts = line.Split('=', 2);
                if (parts.Length != 2 || string.IsNullOrWhiteSpace(parts[0]))
                {
                    throw new Exception($"配置项格式无效: {line}");
                }

                configDict[parts[0].Trim()] = parts[1].Trim();
            }

            return configDict;
        }

        #endregion

        #region Consumer Groups

        private async Task RefreshConsumerGroupsAsync()
        {
            ConsumerGroupStatus = "正在加载消费者组...";
            try
            {
                var groups = await _kafkaService.GetConsumerGroupsAsync(KafkaBootstrapServer, cfg => ApplySaslConfig(cfg));
                ConsumerGroups.Clear();
                foreach (var g in groups.Where(gr => gr.ProtocolType == "consumer"))
                    ConsumerGroups.Add(g);

                ConsumerGroupStatus = $"✓ 已加载 {ConsumerGroups.Count} 个消费者组";
                _logger.Info($"消费者组列表刷新完成，数量: {ConsumerGroups.Count}。");
            }
            catch (Exception ex)
            {
                ConsumerGroupStatus = $"✗ 加载失败: {ex.Message}";
                _logger.Error("刷新消费者组列表失败。", ex);
            }
        }

        private async Task ViewConsumerGroupDetailAsync()
        {
            if (SelectedConsumerGroup == null) return;

            if (_resetInProgress) return;
            var selected = SelectedConsumerGroup;
            ConsumerGroupDetails.Clear();
            LagSummary = "Lag：—";
            ConsumerGroupStatus = $"正在加载 '{selected.GroupId}' 的详情...";
            try
            {
                var details = await _kafkaService.GetConsumerGroupDetailsAsync(
                    KafkaBootstrapServer, selected.GroupId, cfg => ApplySaslConfig(cfg));
                if (selected != SelectedConsumerGroup) return;

                ConsumerGroupDetails = new ObservableCollection<ConsumerGroupDetail>(details);
                LagSummary = OffsetDisplay.Summarize(details.Select(d => d.Lag), "Lag");
                ConsumerGroupStatus = details.Count == 0 ? "无已分配或已提交分区" :
                    $"已加载 {details.Count} 个分区，未提交 {details.Count(d => d.CurrentOffset == null && d.CommitError == null)} 个";
                _logger.Info($"消费者组详情：{selected.GroupId}，{ConsumerGroupStatus}，{LagSummary}。");
            }
            catch (Exception ex)
            {
                if (selected != SelectedConsumerGroup) return;
                ConsumerGroupStatus = $"✗ 加载详情失败: {ex.Message}";
                _logger.Error($"加载消费者组详情失败: {SelectedConsumerGroup?.GroupId}。", ex);
            }
        }

        private async Task DeleteConsumerGroupAsync()
        {
            if (SelectedConsumerGroup == null) return;

            var result = MessageBox.Show($"确定要删除消费者组 '{SelectedConsumerGroup.GroupId}' 吗？",
                "确认删除", MessageBoxButton.YesNo, MessageBoxImage.Warning);

            if (result == MessageBoxResult.Yes)
            {
                try
                {
                    await _kafkaService.DeleteConsumerGroupAsync(
                        KafkaBootstrapServer, SelectedConsumerGroup.GroupId, cfg => ApplySaslConfig(cfg));
                    ConsumerGroupStatus = $"✓ 消费者组 '{SelectedConsumerGroup.GroupId}' 已删除";
                    _logger.Info($"消费者组已删除: {SelectedConsumerGroup.GroupId}。");
                    await RefreshConsumerGroupsAsync();
                }
                catch (Exception ex)
                {
                    ConsumerGroupStatus = $"✗ 删除失败: {ex.Message}";
                    _logger.Error($"删除消费者组失败: {SelectedConsumerGroup?.GroupId}。", ex);
                    MessageBox.Show($"删除消费者组失败: {ex.Message}", "错误", MessageBoxButton.OK, MessageBoxImage.Error);
                }
            }
        }

        private async Task ResetConsumerGroupOffsetAsync()
        {
            var selected = SelectedConsumerGroup;
            if (selected == null || _resetInProgress) return;
            if (ConsumerGroupDetails.Count == 0)
            {
                ConsumerGroupStatus = "请先查看 Lag，核对分区及已提交位点。";
                return;
            }
            var details = ConsumerGroupDetails.ToList();
            var strategy = ResetOffsetStrategy;
            var offset = ResetOffsetValue;
            var submitted = false;

            try
            {
                if (details.Any(d => d.GroupId != selected.GroupId))
                    throw new InvalidOperationException("分区与所选消费者组不一致，请重新加载。");
                if (strategy == "specific" && (!offset.HasValue || offset.Value < 0))
                    throw new ArgumentException("请填写非负的目标偏移量。");
                var resetTimestamp = strategy == "timestamp"
                    ? ResolveDateTimeInput(ResetOffsetTimestamp, ResetOffsetTimeText, "偏移量重置时间")
                    : ResetOffsetTimestamp;
                var preview = BuildResetOffsetPreview(selected.GroupId, details, strategy, offset, resetTimestamp);
                _resetInProgress = true;
                if (!Views.ResetPreviewDialog.Confirm(preview) || selected != SelectedConsumerGroup ||
                    !details.SequenceEqual(ConsumerGroupDetails)) return;

                if (strategy == "timestamp")
                {
                    ResetOffsetTimestamp = resetTimestamp;
                    ResetOffsetTimeText = resetTimestamp.ToString("HH:mm:ss");
                }

                ConsumerGroupStatus = "正在重置偏移量...";
                submitted = true;
                if (!await _kafkaService.ResetConsumerGroupOffsetsAsync(
                    KafkaBootstrapServer, selected.GroupId, details, strategy, offset, resetTimestamp, ApplySaslConfig))
                    throw new InvalidOperationException("未确认重置成功。");

                if (selected == SelectedConsumerGroup)
                    ConsumerGroupStatus = $"✓ 消费者组 '{selected.GroupId}' 已重置，请重新加载查看详情";
                _logger.Info($"消费者组偏移量重置成功: {selected.GroupId}, strategy={strategy}。");
            }
            catch (Exception ex)
            {
                var note = submitted ? "请重新加载并核对各分区实际位点后再试。" : "";
                var error = $"重置 '{selected.GroupId}' 失败: {ex.Message} {note}";
                if (selected == SelectedConsumerGroup) ConsumerGroupStatus = error;
                _logger.Error($"重置消费者组偏移量失败: {selected.GroupId}, strategy={strategy}。", ex);
                MessageBox.Show(error, "错误", MessageBoxButton.OK, MessageBoxImage.Error);
            }
            finally
            {
                _resetInProgress = false;
                if (submitted && selected == SelectedConsumerGroup)
                {
                    ConsumerGroupDetails.Clear();
                    LagSummary = "Lag：—";
                }
            }
        }

        #endregion

        #region Cluster

        private async Task RefreshClusterInfoAsync()
        {
            ClusterInfo = null;
            ClusterStatus = "正在获取集群信息...";
            try
            {
                ClusterInfo = await _kafkaService.GetClusterInfoAsync(KafkaBootstrapServer, cfg => ApplySaslConfig(cfg));
                var summary = $"Broker: {ClusterInfo.BrokerCount}，Topic: {ClusterInfo.TopicCount}";
                ClusterStatus = ClusterInfo.ClusterId == null || ClusterInfo.ControllerId == null
                    ? $"部分集群标识未获取，已显示为未知。{summary}"
                    : $"✓ 集群信息已更新。{summary}";
                _logger.Info($"集群信息刷新完成: cluster={ClusterInfo.ClusterId ?? "未知"}, controller={ClusterInfo.ControllerId?.ToString() ?? "未知"}, {summary}。");
            }
            catch (Exception ex)
            {
                ClusterStatus = $"✗ 获取失败: {ex.Message}";
                _logger.Error("刷新集群信息失败。", ex);
            }
        }

        #endregion

        #region Message Browser

        private BrowseQuery CurrentBrowseQuery() => new(BrowseTopic?.Trim(), BrowseGroupId?.Trim(),
            BrowseByTimestamp, BrowseCount, BrowseByTimestamp ? null : BrowsePartition,
            BrowseByTimestamp ? null : BrowseOffset, BrowseByTimestamp ? BrowseTimestamp?.Date : null,
            BrowseByTimestamp ? BrowseTimeText?.Trim() : null);

        private Task BrowseOnConnectionAsync(bool next)
        {
            if (!string.IsNullOrWhiteSpace(KafkaBootstrapServer))
                return RunOnConnectionAsync(() => ReadBrowserPageAsync(next));
            BrowseResults.Status = "请先选择连接或输入 Broker 地址。";
            return Task.CompletedTask;
        }

        private string KeptBrowsePageNote => BrowseResults.HasPage ? " 仍显示上次成功读取的页。" : "";

        private async Task ReadBrowserPageAsync(bool next)
        {
            if (IsBrowsing) return;
            var query = CurrentBrowseQuery();
            if (string.IsNullOrWhiteSpace(query.Topic) || query.Count is < 1 or > MessageRecord.MaxPageSize ||
                query.Partition < 0 || query.Start < 0)
            {
                BrowseResults.Status = "请填写 Topic，读取条数需为 1 至 1000，分区和偏移量需为非负整数。" + KeptBrowsePageNote;
                return;
            }

            long? start = query.Start;
            if (next)
            {
                if (_browseCursor == null || _browseCursor.Query != query)
                {
                    BrowseResults.Status = "仅指定分区且未更改查询条件时可续读。请先读取消息。" + KeptBrowsePageNote;
                    return;
                }
                start = _browseCursor.Next;
            }

            // Validate local time before discarding a previous result page.
            DateTime? timestamp;
            try
            {
                timestamp = query.ByTime ? ResolveDateTimeInput(query.Date ?? throw new ArgumentException("请选择浏览起始日期。"),
                    query.TimeText, "消息浏览时间") : null;
            }
            catch (ArgumentException ex)
            {
                BrowseResults.Status = ex.Message + KeptBrowsePageNote;
                return;
            }

            IsBrowsing = true;
            if (!next)
            {
                SetBrowseCursor(null);
                BrowseResults.ClearPage();
            }

            BrowseResults.Status = next ? "正在续读，成功后将替换当前页…" : "正在读取消息…";
            try
            {
                var messages = timestamp.HasValue
                    ? await _kafkaService.ConsumeFromTimestampAsync(KafkaBootstrapServer, query.Topic,
                        timestamp.Value, query.Count, query.Group, ApplySaslConfig)
                    : await _kafkaService.BrowseMessagesAsync(KafkaBootstrapServer, query.Topic, query.Partition,
                        start, query.Count, query.Group, ApplySaslConfig);

                if (query != CurrentBrowseQuery())
                {
                    BrowseResults.Status = "读取期间查询条件已变化，未使用本次结果。请重新读取。" + KeptBrowsePageNote;
                    return;
                }

                if (messages.Any(m => m.Topic != query.Topic || m.Offset < 0 ||
                    (query.Partition.HasValue && m.Partition != query.Partition) || m.Offset < start))
                    throw new InvalidOperationException("结果与请求的 Topic、分区或偏移量不匹配。");

                var scope = timestamp.HasValue
                    ? $"Topic: {query.Topic}  ·  全部分区  ·  从 {timestamp:yyyy-MM-dd HH:mm:ss}"
                    : $"Topic: {query.Topic}  ·  {(query.Partition.HasValue ? $"分区 {query.Partition}" : "全部分区")}  ·  {(start.HasValue ? $"从偏移 {start}" : "从最早位点")}";
                if (messages.Count == 0)
                {
                    if (!next) BrowseResults.DisplayPage(query.Topic, scope, messages);
                    BrowseResults.Status = next ? "没有读到下一页消息，保留当前页，可稍后重试。" : "未读到消息，请检查查询条件。";
                    _logger.Info($"消息浏览未命中数据: topic={query.Topic}, partition={(query.Partition?.ToString() ?? "all")}。");
                    return;
                }

                // Only explicit single-partition offset queries can advance an offset cursor.
                long? nextOffset = query.Partition.HasValue ? checked(messages.Max(m => m.Offset) + 1) : null;
                if (next) BrowseOffset = start;
                SetBrowseCursor(nextOffset.HasValue ? new BrowseCursor(query with { Start = start }, nextOffset.Value) : null);
                BrowseResults.DisplayPage(query.Topic, scope, messages);
                BrowseResults.Status = next ? $"已读取 {messages.Count} 条消息并替换上一页。" : $"已读取 {messages.Count} 条消息。";
                _logger.Info($"消息浏览成功: topic={query.Topic}, count={messages.Count}, byTimestamp={query.ByTime}。");
            }
            catch (Exception ex)
            {
                _logger.Error($"消息浏览失败: topic={query.Topic}。", ex);
                BrowseResults.Status = $"浏览消息失败：{ex.Message}" + KeptBrowsePageNote;
            }
            finally { IsBrowsing = false; }
        }

        private void LoadProducerDraft(MessageRecord message)
        {
            ProducerTopic = message.Topic;
            ProducerPartition = message.Partition;
            ProducerKey = message.Key;
            ProducerMessage = message.Value;
            ProducerHeaders = string.Join(Environment.NewLine, message.Headers.Select(h => $"{h.Key}={h.Value}"));
            SelectedTabIndex = 0;
            ProducerStatus = "✓ 已从浏览结果载入生产模板";
            _logger.Info($"已将浏览消息复制为生产模板: topic={message.Topic}, partition={message.Partition}, offset={message.Offset}。");
        }

        internal static string BuildResetOffsetPreview(string groupId, List<ConsumerGroupDetail> details,
            string strategy, long? offset, DateTime timestamp)
        {
            var targets = OffsetSnapshot.ResetTargets(groupId, details);
            var strategyText = strategy switch
            {
                "earliest" => "执行时的最早可用偏移",
                "latest" => "执行时的最新偏移",
                "specific" => $"指定偏移 {offset}",
                "timestamp" => $"本地时间 {timestamp:yyyy-MM-dd HH:mm:ss}（无匹配时使用该分区末尾）",
                _ => throw new ArgumentException("不支持的重置策略。")
            };
            var lines = details.Select(d => d.CurrentOffset.HasValue
                ? $"重置  {d.TopicPartitionText}：当前 {d.CurrentOffset}，范围 [{d.LogStartOffset}, {d.LogEndOffset}]，{d.OffsetStatus}"
                : $"排除  {d.TopicPartitionText}：未提交");
            return $"消费者组：{groupId}\n策略：{strategyText}\n" +
                $"重置 {targets.Count} 个分区，排除 {details.Count - targets.Count} 个未提交分区。\n" +
                "以下水位为查询时快照，提交前将复查范围和位点。\n\n" + string.Join("\n", lines);
        }

        #endregion

        #region Window

        private void WindowClosing()
        {
            _consumerCts.Cancel();
            _logger.Info("主窗口关闭，已请求停止后台消费。");
        }

        private static DateTime ResolveDateTimeInput(DateTime date, string timeText, string fieldName)
        {
            if (string.IsNullOrWhiteSpace(timeText))
            {
                return date.Date;
            }

            if (TimeSpan.TryParseExact(timeText.Trim(), new[] { @"hh\:mm", @"hh\:mm\:ss" },
                System.Globalization.CultureInfo.InvariantCulture, out var time))
            {
                return date.Date.Add(time);
            }

            throw new ArgumentException($"{fieldName}格式无效，请输入 HH:mm 或 HH:mm:ss。");
        }

        #endregion
    }
}
