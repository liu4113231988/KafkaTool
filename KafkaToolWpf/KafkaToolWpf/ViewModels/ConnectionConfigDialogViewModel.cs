using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using System;
using Microsoft.Win32;
using Prism.Commands;
using Prism.Dialogs;
using Prism.Mvvm;
using System.Collections.Generic;
using System.Collections.ObjectModel;
using System.IO;
using System.Linq;
using System.Text.Json;
using System.Windows;

namespace KafkaToolWpf.ViewModels
{
    public class ConnectionConfigDialogViewModel : BindableBase, IDialogAware
    {
        private Action<IReadOnlyList<ConnectionConfig>, int> _commit;
        private int _activeIndex = -1;
        private bool _refreshing;
        private ConnectionConfig _baseline;
        private string _status;
        public string Status
        {
            get => _status;
            private set => SetProperty(ref _status, value);
        }

        private ObservableCollection<ConnectionConfig> _connections = new();
        public ObservableCollection<ConnectionConfig> Connections
        {
            get => _connections;
            private set => SetProperty(ref _connections, value);
        }

        private ConnectionConfig _selectedConnection;
        public ConnectionConfig SelectedConnection
        {
            get => _selectedConnection;
            set
            {
                if (_refreshing || ReferenceEquals(value, _selectedConnection)) return;
                if (!CanDiscard())
                {
                    // WPF has already moved the highlight; restore it after the binding transfer.
                    Application.Current.Dispatcher.BeginInvoke(new Action(() => RaisePropertyChanged(nameof(SelectedConnection))));
                    return;
                }
                SetEditor(value);
            }
        }

        private string _editName;
        public string EditName
        {
            get => _editName;
            set => SetProperty(ref _editName, value);
        }

        private string _editBootstrapServers;
        public string EditBootstrapServers
        {
            get => _editBootstrapServers;
            set => SetProperty(ref _editBootstrapServers, value);
        }

        private bool _editUseSasl;
        public bool EditUseSasl
        {
            get => _editUseSasl;
            set => SetProperty(ref _editUseSasl, value);
        }

        private string _editSaslMechanism = "PLAIN";
        public string EditSaslMechanism
        {
            get => _editSaslMechanism;
            set => SetProperty(ref _editSaslMechanism, value);
        }

        private string _editSaslUsername;
        public string EditSaslUsername
        {
            get => _editSaslUsername;
            set => SetProperty(ref _editSaslUsername, value);
        }

        private string _editSaslPassword;
        public string EditSaslPassword
        {
            get => _editSaslPassword;
            set => SetProperty(ref _editSaslPassword, value);
        }

        private bool _editUseSsl;
        public bool EditUseSsl
        {
            get => _editUseSsl;
            set => SetProperty(ref _editUseSsl, value);
        }

        private string _editSslCaLocation;
        public string EditSslCaLocation
        {
            get => _editSslCaLocation;
            set => SetProperty(ref _editSslCaLocation, value);
        }

        private string _editSslCertificateLocation;
        public string EditSslCertificateLocation
        {
            get => _editSslCertificateLocation;
            set => SetProperty(ref _editSslCertificateLocation, value);
        }

        private string _editSslKeyLocation;
        public string EditSslKeyLocation
        {
            get => _editSslKeyLocation;
            set => SetProperty(ref _editSslKeyLocation, value);
        }

        private bool _editSslSkipVerify;
        public bool EditSslSkipVerify
        {
            get => _editSslSkipVerify;
            set => SetProperty(ref _editSslSkipVerify, value);
        }

        public DelegateCommand AddConnectionCommand { get; }
        public DelegateCommand NewConnectionCommand { get; }
        public DelegateCommand DeleteConnectionCommand { get; }
        public DelegateCommand DuplicateConnectionCommand { get; }
        public DelegateCommand CloseCommand { get; }
        public DelegateCommand SelectAndCloseCommand { get; }
        public DelegateCommand ImportCommand { get; }
        public DelegateCommand ExportCommand { get; }

        public IReadOnlyList<string> SaslMechanismOptions => ConnectionStore.Mechanisms;

        public string UpsertButtonText => SelectedConnection == null ? "添加连接" : "保存编辑";

        public ConnectionConfigDialogViewModel()
        {
            AddConnectionCommand = new DelegateCommand(() => SaveEditor(false));
            NewConnectionCommand = new DelegateCommand(() => { if (CanDiscard()) SetEditor(null); });
            DuplicateConnectionCommand = new DelegateCommand(DuplicateConnection);
            DeleteConnectionCommand = new DelegateCommand(DeleteConnection);
            CloseCommand = new DelegateCommand(() => RequestClose.Invoke());
            SelectAndCloseCommand = new DelegateCommand(SelectAndClose);
            ImportCommand = new DelegateCommand(ImportConnections);
            ExportCommand = new DelegateCommand(ExportConnections);
        }

        private bool IsDirty => _baseline != null && !_baseline.HasSameSettings(BuildConnectionFromEditor());

        private static bool Confirm(string message) =>
            MessageBox.Show(message, "连接管理", MessageBoxButton.YesNo, MessageBoxImage.Warning,
                MessageBoxResult.No) == MessageBoxResult.Yes;

        private bool CanDiscard() => !IsDirty || Confirm("当前编辑尚未保存，确定放弃这些修改吗？");

        private void SetEditor(ConnectionConfig profile)
        {
            SetProperty(ref _selectedConnection, profile, nameof(SelectedConnection));
            CopyToEditor(profile ?? new ConnectionConfig());
            _baseline = BuildConnectionFromEditor();
            RaisePropertyChanged(nameof(UpsertButtonText));
            Status = "";
        }

        private void DuplicateConnection()
        {
            if (SelectedConnection == null) { Status = "请先选择要复制的连接。"; return; }
            if (!CanDiscard()) return;

            var copy = SelectedConnection.Copy();
            var name = copy.Name + " - 副本";
            copy.Name = name;
            for (var n = 2; Connections.Any(c => string.Equals(c.Name.Trim(), copy.Name, StringComparison.OrdinalIgnoreCase)); n++)
                copy.Name = $"{name} {n}";

            SetEditor(null);
            CopyToEditor(copy);
            Status = "副本尚未保存，请确认后添加。";
        }

        private void CopyToEditor(ConnectionConfig src)
        {
            EditName = src.Name;
            EditBootstrapServers = src.BootstrapServers;
            EditUseSasl = src.UseSasl;
            EditSaslMechanism = src.SaslMechanism ?? "PLAIN";
            EditSaslUsername = src.SaslUsername;
            EditSaslPassword = src.SaslPassword;
            EditUseSsl = src.UseSsl;
            EditSslCaLocation = src.SslCaLocation;
            EditSslCertificateLocation = src.SslCertificateLocation;
            EditSslKeyLocation = src.SslKeyLocation;
            EditSslSkipVerify = src.SslSkipVerify;
        }

        private bool SaveEditor(bool activate)
        {
            var index = SelectedConnection == null ? Connections.Count : Connections.IndexOf(SelectedConnection);
            if (index < 0) { Status = "原连接已不存在，请重新选择。"; return false; }
            var next = Connections.Select(p => p.Copy()).ToList();
            var edited = SelectedConnection != null && !IsDirty ? SelectedConnection.Copy() : BuildConnectionFromEditor();
            if (index == next.Count) next.Add(edited);
            else next[index] = edited;

            return Commit(next, activate || Connections.Count == 0 ? index : _activeIndex, index);
        }

        private void DeleteConnection()
        {
            if (SelectedConnection == null) { Status = "请先选择要删除的连接。"; return; }
            var index = Connections.IndexOf(SelectedConnection);
            var next = Connections.Where((_, i) => i != index).ToList();
            var active = _activeIndex == index ? (next.Count == 0 ? -1 : 0)
                : _activeIndex > index ? _activeIndex - 1 : _activeIndex;
            var note = _activeIndex != index ? "" : active < 0
                ? "删除后将清空当前连接。" : $"删除后将切换到「{next[active].Name}」。";
            if (!Confirm($"确定删除「{SelectedConnection.Name}」并立即保存吗？{note}" +
                (IsDirty ? "未保存的编辑将丢失。" : ""))) return;
            Commit(next, active, Math.Min(index, next.Count - 1));
        }

        private void SelectAndClose()
        {
            if (SelectedConnection == null && !IsDirty) { Status = "请先选择或填写连接。"; return; }
            if (IsDirty && !Confirm("当前编辑尚未保存，是否保存并切换到此连接？")) return;
            if (SaveEditor(true)) RequestClose.Invoke();
        }

        private bool Commit(IReadOnlyList<ConnectionConfig> next, int activeIndex, int editorIndex)
        {
            try
            {
                ConnectionStore.Validate(next);
                _commit(next, activeIndex);
            }
            catch (InvalidDataException ex) { Status = ex.Message; return false; }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidOperationException)
            {
                Status = $"保存失败：{ex.Message}";
                return false;
            }

            // Only replace observable items after a successful disk commit. In-place
            // mutation of ConnectionConfig does not refresh DisplayMemberPath=Name.
            Refresh(next, activeIndex, editorIndex);
            Status = "已保存";
            return true;
        }

        private void Refresh(IReadOnlyList<ConnectionConfig> profiles, int activeIndex, int editorIndex)
        {
            _refreshing = true;
            try
            {
                _activeIndex = activeIndex;
                Connections = new ObservableCollection<ConnectionConfig>(profiles.Select(p => p.Copy()));
                SetEditor(editorIndex < 0 ? null : Connections[editorIndex]);
            }
            finally { _refreshing = false; }
        }

        private ConnectionConfig BuildConnectionFromEditor()
        {
            return new ConnectionConfig
            {
                Name = EditName?.Trim(),
                BootstrapServers = EditBootstrapServers?.Trim(),
                UseSasl = EditUseSasl,
                SaslMechanism = EditSaslMechanism,
                SaslUsername = EditSaslUsername?.Trim(),
                SaslPassword = EditSaslPassword,
                UseSsl = EditUseSsl,
                SslCaLocation = EditSslCaLocation?.Trim(),
                SslCertificateLocation = EditSslCertificateLocation?.Trim(),
                SslKeyLocation = EditSslKeyLocation?.Trim(),
                SslSkipVerify = EditSslSkipVerify
            };
        }

        private void ImportConnections()
        {
            var dialog = new OpenFileDialog
            {
                Filter = "JSON files (*.json)|*.json|All files (*.*)|*.*",
                Title = "导入连接配置"
            };

            if (dialog.ShowDialog() != true)
            {
                return;
            }

            try
            {
                var imported = ConnectionStore.Read(dialog.FileName);
                if (imported.Count == 0) { Status = "导入文件没有连接，未替换现有配置。"; return; }
                if (!Confirm($"导入将替换并保存全部 {Connections.Count} 个连接，切换至「{imported[0].Name}」。" +
                    (IsDirty ? "当前编辑将丢失。" : "") + "是否继续？")) return;
                Commit(imported, 0, 0);
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or JsonException or InvalidDataException)
            {
                Status = ex is InvalidDataException ? ex.Message : "导入失败，请检查文件权限和 JSON 格式。";
            }
        }

        private void ExportConnections()
        {
            var dialog = new SaveFileDialog
            {
                Filter = "JSON files (*.json)|*.json|All files (*.*)|*.*",
                FileName = "kafka-connections.json",
                Title = "导出连接配置"
            };

            if (dialog.ShowDialog() != true)
            {
                return;
            }

            if (string.Equals(Path.GetFullPath(dialog.FileName), ConnectionStore.LocalPath, StringComparison.OrdinalIgnoreCase))
            {
                Status = "请选择其他导出路径，不能覆盖应用配置。";
                return;
            }
            if (!Confirm("仅导出已保存的连接，文件可能包含明文密码。请妥善保管，是否继续？")) return;
            try
            {
                ConnectionStore.Write(dialog.FileName, Connections, _activeIndex);
                Status = "已导出保存的连接。";
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or InvalidDataException)
            {
                Status = "导出失败，请检查保存路径和文件权限。";
            }
        }

        public DialogCloseListener RequestClose { get; set; } = new DialogCloseListener();
        public bool CanCloseDialog() => CanDiscard();
        public void OnDialogClosed() { }

        public void OnDialogOpened(IDialogParameters parameters)
        {
            var profiles = parameters.GetValue<ObservableCollection<ConnectionConfig>>("connections");
            var activeIndex = parameters.GetValue<int>("activeIndex");
            _commit = parameters.GetValue<Action<IReadOnlyList<ConnectionConfig>, int>>("commit");
            Refresh(profiles, activeIndex, activeIndex);
        }
    }
}
