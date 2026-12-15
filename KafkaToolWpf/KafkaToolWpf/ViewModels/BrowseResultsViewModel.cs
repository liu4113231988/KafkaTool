using KafkaToolWpf.Models;
using Microsoft.Win32;
using Prism.Commands;
using Prism.Mvvm;
using System;
using System.Collections.Generic;
using System.Text.Encodings.Web;
using System.Text.Unicode;
using System.IO;
using System.Linq;
using System.Runtime.InteropServices;
using System.Text.Json;

namespace KafkaToolWpf.ViewModels
{
    public sealed class BrowseResultsViewModel : BindableBase
    {
        internal const string IdleStatus = "输入 Topic 后读取消息。浏览不会加入消费者组，也不会提交位点。";
        private static readonly JsonSerializerOptions IndentedJson = new() { WriteIndented = true };
        private static readonly JsonSerializerOptions FormattedBodyJson = new()
        {
            WriteIndented = true,
            Encoder = JavaScriptEncoder.Create(UnicodeRanges.All)
        };
        private readonly Action<MessageRecord> _loadProducerDraft;
        private readonly Action<string> _copyText;
        private IReadOnlyList<MessageRecord> _allMessages = Array.Empty<MessageRecord>();
        private IReadOnlyList<MessageRecord> _messages = Array.Empty<MessageRecord>();
        private string _topic;
        private string _pageScope = "当前页尚无结果";
        private string _status = IdleStatus;
        private string _filterText;
        private MessageRecord _selectedMessage;
        private bool _isBusy;

        public IReadOnlyList<MessageRecord> Messages
        {
            get => _messages;
            private set => SetProperty(ref _messages, value);
        }

        public MessageRecord SelectedMessage
        {
            get => _selectedMessage;
            set
            {
                if (SetProperty(ref _selectedMessage, value != null && Messages.Contains(value) ? value : null))
                    UpdateActions();
            }
        }

        public string PageScope
        {
            get => _pageScope;
            private set => SetProperty(ref _pageScope, value);
        }

        public string Status
        {
            get => _status;
            internal set => SetProperty(ref _status, value);
        }

        public string PageCountText => $"显示 {Messages.Count} / {_allMessages.Count} 条";
        public string EmptyListText => _allMessages.Count > 0 ? "当前页没有符合筛选条件的消息。" : "这里显示本次读取的消息。";
        public bool ShowEmptyList => Messages.Count == 0 && !IsBusy;
        public bool HasPage => _allMessages.Count > 0;

        public string FilterText
        {
            get => _filterText;
            set
            {
                if (SetProperty(ref _filterText, value))
                    ApplyFilter(SelectedMessage);
            }
        }

        public bool IsBusy
        {
            get => _isBusy;
            internal set
            {
                if (SetProperty(ref _isBusy, value))
                {
                    RaisePropertyChanged(nameof(ShowEmptyList));
                    UpdateActions();
                }
            }
        }

        public DelegateCommand ExportCommand { get; }
        public DelegateCommand CopyMessageCommand { get; }
        public DelegateCommand CopyFormattedJsonCommand { get; }
        public DelegateCommand CopyToProducerCommand { get; }
        private bool HasVisibleSelection => !IsBusy && SelectedMessage != null && Messages.Contains(SelectedMessage);

        internal BrowseResultsViewModel(Action<MessageRecord> loadProducerDraft, Action<string> copyText)
        {
            _loadProducerDraft = loadProducerDraft;
            _copyText = copyText;
            ExportCommand = new DelegateCommand(ExportMessages, () => !IsBusy && Messages.Count > 0);
            CopyMessageCommand = new DelegateCommand(CopyMessage, () => HasVisibleSelection);
            CopyFormattedJsonCommand = new DelegateCommand(CopyFormattedJson, () => HasVisibleSelection);
            CopyToProducerCommand = new DelegateCommand(CopyToProducer, () => HasVisibleSelection);
        }

        internal void DisplayPage(string topic, string scope, IReadOnlyList<MessageRecord> messages)
        {
            _topic = topic;
            PageScope = scope;
            _allMessages = messages.ToArray();
            ApplyFilter(null);
        }

        internal void ClearPage(bool clearFilter = false)
        {
            _allMessages = Array.Empty<MessageRecord>();
            _topic = null;
            PageScope = "当前页尚无结果";
            if (clearFilter) FilterText = null;
            ApplyFilter(null);
        }

        private void ApplyFilter(MessageRecord previous)
        {
            var filter = FilterText?.Trim();
            Messages = string.IsNullOrWhiteSpace(filter) ? _allMessages
                : _allMessages.Where(m =>
                    (m.Key?.Contains(filter, StringComparison.OrdinalIgnoreCase) ?? false) ||
                    (m.Value?.Contains(filter, StringComparison.OrdinalIgnoreCase) ?? false) ||
                    m.FormattedHeaders.Contains(filter, StringComparison.OrdinalIgnoreCase) ||
                    (m.Topic?.Contains(filter, StringComparison.OrdinalIgnoreCase) ?? false)).ToArray();
            SelectedMessage = previous != null && Messages.Contains(previous) ? previous : Messages.FirstOrDefault();
            RaisePropertyChanged(nameof(PageCountText));
            RaisePropertyChanged(nameof(EmptyListText));
            RaisePropertyChanged(nameof(ShowEmptyList));
            UpdateActions();
        }

        private void UpdateActions()
        {
            ExportCommand.RaiseCanExecuteChanged();
            CopyMessageCommand.RaiseCanExecuteChanged();
            CopyFormattedJsonCommand.RaiseCanExecuteChanged();
            CopyToProducerCommand.RaiseCanExecuteChanged();
        }

        private void CopyMessage()
        {
            if (!HasVisibleSelection) return;

            TryCopyText(JsonSerializer.Serialize(SelectedMessage, IndentedJson), "已复制所选消息（JSON）。");
        }

        private void CopyFormattedJson()
        {
            if (!HasVisibleSelection) return;

            var body = SelectedMessage.Value;
            if (string.IsNullOrWhiteSpace(body))
            {
                Status = "消息正文为空，未复制。";
                return;
            }

            try
            {
                using var document = JsonDocument.Parse(body);
                var formatted = JsonSerializer.Serialize(document.RootElement, FormattedBodyJson);
                TryCopyText(formatted, "已复制格式化后的 JSON 正文。");
            }
            catch (JsonException)
            {
                Status = "消息正文不是有效的 JSON，未复制。";
            }
        }

        private void TryCopyText(string text, string successStatus)
        {
            try
            {
                _copyText(text);
                Status = successStatus;
            }
            catch (ExternalException)
            {
                Status = "无法写入剪贴板，可能正被其他程序使用，请重试。";
            }
        }

        private void CopyToProducer()
        {
            if (!HasVisibleSelection) return;
            if (!SelectedMessage.CanCopyToProducer)
            {
                Status = "生产模板无法无损表示空值消息或这些 Headers，请用「复制消息」获取 JSON。";
                return;
            }
            _loadProducerDraft(SelectedMessage);
        }

        private void ExportMessages()
        {
            if (IsBusy || Messages.Count == 0) return;

            var dialog = new SaveFileDialog
            {
                Filter = "JSON files (*.json)|*.json|CSV files (*.csv)|*.csv",
                FileName = $"{_topic}-messages.json",
                Title = "导出当前筛选结果"
            };

            if (dialog.ShowDialog() != true) return;
            try
            {
                SaveExport(dialog.FileName);
                Status = $"已导出当前筛选结果：{Messages.Count} 条。";
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or JsonException or ArgumentException)
            {
                Status = $"导出失败，请检查路径和文件权限：{ex.Message}";
            }
        }

        internal void SaveExport(string path)
        {
            var temp = Path.Combine(Path.GetDirectoryName(Path.GetFullPath(path)), $".messages-{System.Guid.NewGuid():N}.tmp");
            try
            {
                using (var stream = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    if (Path.GetExtension(path).Equals(".csv", System.StringComparison.OrdinalIgnoreCase))
                    {
                        using var writer = new StreamWriter(stream);
                        writer.WriteLine("Topic,Partition,Offset,Timestamp,Key,Value,Headers");
                        foreach (var m in Messages)
                            writer.WriteLine(string.Join(",", Csv(m.Topic), Csv(m.Partition.ToString()),
                                Csv(m.Offset.ToString()), Csv(m.FormattedTimestamp), Csv(m.Key), Csv(m.Value), Csv(m.FormattedHeaders)));
                    }
                    else
                    {
                        JsonSerializer.Serialize(stream, Messages, IndentedJson);
                    }
                }
                if (File.Exists(path)) File.Replace(temp, path, null);
                else File.Move(temp, path);
            }
            finally
            {
                if (File.Exists(temp)) File.Delete(temp);
            }
        }

        private static string Csv(string value)
        {
            var safe = value ?? string.Empty;
            if (safe.Contains('"'))
            {
                safe = safe.Replace("\"", "\"\"");
            }
            return $"\"{safe}\"";
        }
    }
}
