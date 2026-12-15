using KafkaToolWpf.Models;
using Microsoft.Win32;
using Prism.Commands;
using Prism.Dialogs;
using Prism.Mvvm;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Windows;

namespace KafkaToolWpf.ViewModels
{
    public class BrowseMessageDialogViewModel : BindableBase, IDialogAware
    {
        private List<MessageRecord> _allMessages = new();
        private List<MessageRecord> _messages = new();
        public List<MessageRecord> Messages
        {
            get => _messages;
            set => SetProperty(ref _messages, value);
        }

        private MessageRecord _selectedMessage;
        public MessageRecord SelectedMessage
        {
            get => _selectedMessage;
            set => SetProperty(ref _selectedMessage, value);
        }

        private string _topicName;
        public string TopicName
        {
            get => _topicName;
            set => SetProperty(ref _topicName, value);
        }

        private string _filterText;
        public string FilterText
        {
            get => _filterText;
            set
            {
                SetProperty(ref _filterText, value);
                ApplyFilter();
            }
        }

        public DelegateCommand CloseCommand { get; }
        public DelegateCommand ExportCommand { get; }
        public DelegateCommand CopyToProducerCommand { get; }

        public BrowseMessageDialogViewModel()
        {
            CloseCommand = new DelegateCommand(Close);
            ExportCommand = new DelegateCommand(ExportMessages);
            CopyToProducerCommand = new DelegateCommand(CopyToProducer);
        }

        private void Close()
        {
            RequestClose.Invoke(new DialogParameters { { "action", "close" } });
        }

        private void ApplyFilter()
        {
            var filter = FilterText?.Trim();
            var previous = SelectedMessage;
            Messages = _allMessages
                .Where(m => string.IsNullOrWhiteSpace(filter) ||
                    (m.Key?.Contains(filter, System.StringComparison.OrdinalIgnoreCase) ?? false) ||
                    (m.Value?.Contains(filter, System.StringComparison.OrdinalIgnoreCase) ?? false) ||
                    m.FormattedHeaders.Contains(filter, System.StringComparison.OrdinalIgnoreCase) ||
                    (m.Topic?.Contains(filter, System.StringComparison.OrdinalIgnoreCase) ?? false))
                .ToList();
            SelectedMessage = Messages.Contains(previous) ? previous : Messages.FirstOrDefault();
        }

        private void ExportMessages()
        {
            var dialog = new SaveFileDialog
            {
                Filter = "JSON files (*.json)|*.json|CSV files (*.csv)|*.csv|All files (*.*)|*.*",
                FileName = $"{TopicName}-messages.json",
                Title = "导出消息"
            };

            if (dialog.ShowDialog() != true)
            {
                return;
            }

            try
            {
                SaveExport(dialog.FileName);
                MessageBox.Show("消息已导出。", "导出成功", MessageBoxButton.OK, MessageBoxImage.Information);
            }
            catch (System.Exception ex) when (ex is IOException or System.UnauthorizedAccessException or JsonException or System.ArgumentException)
            {
                MessageBox.Show($"导出失败，请检查路径和文件权限：{ex.Message}", "导出失败",
                    MessageBoxButton.OK, MessageBoxImage.Error);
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
                        JsonSerializer.Serialize(stream, Messages, new JsonSerializerOptions { WriteIndented = true });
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

        private void CopyToProducer()
        {
            if (SelectedMessage == null || !Messages.Contains(SelectedMessage))
            {
                MessageBox.Show("请先选择一条消息。", "提示", MessageBoxButton.OK, MessageBoxImage.Information);
                return;
            }

            if (!SelectedMessage.CanCopyToProducer)
            {
                MessageBox.Show("当前文本模板不能无损表示空值消息或这些 Headers，请导出 JSON 查看原始内容。",
                    "无法复制", MessageBoxButton.OK, MessageBoxImage.Warning);
                return;
            }
            RequestClose.Invoke(new DialogParameters
            {
                { "action", "copyToProducer" },
                { "message", SelectedMessage }
            });
        }

        public DialogCloseListener RequestClose { get; set; } = new DialogCloseListener();
        public bool CanCloseDialog() => true;
        public void OnDialogClosed() { }

        public void OnDialogOpened(IDialogParameters parameters)
        {
            var messages = parameters.GetValue<List<MessageRecord>>("messages");
            if (messages != null)
            {
                _allMessages = messages;
                Messages = messages.ToList();
                SelectedMessage = Messages.FirstOrDefault();
            }

            var topic = parameters.GetValue<string>("topic");
            if (!string.IsNullOrEmpty(topic))
                TopicName = topic;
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
