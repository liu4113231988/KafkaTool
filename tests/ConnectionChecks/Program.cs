using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using KafkaToolWpf.ViewModels;
using Microsoft.Win32;
using Prism.Dialogs;
using System.Windows;
using System.Windows.Input;
using System.Reflection;
using Confluent.Kafka;

static void Check(bool condition, string message)
{
    if (!condition) throw new Exception(message);
}

static void Run(ICommand command) => command.Execute(null);

var directory = Directory.CreateTempSubdirectory("KafkaTool-checks-");
try
{
    var path = Path.Combine(directory.FullName, "connections.json");
    ClusterChecks.Run(path);
    BrowseChecks.Run(path);
    OffsetChecks.Run(path).GetAwaiter().GetResult();
    var dialogs = new TestDialogs();
    MainWindowViewModel Start() => new(null, dialogs, new NoLog(), path);
    var first = new ConnectionConfig { Name = "First", BootstrapServers = "a.invalid:9092" };
    var second = new ConnectionConfig { Name = "Active", BootstrapServers = "b.invalid:9092" };
    ConnectionStore.Write(path, new[] { first, second });
    var main = Start();
    main.CurrentConnection = main.Connections[1];
    main.TopicDetail = new TopicInfo();
    main.ClusterInfo = new ClusterInfo();
    main.ConsumerGroupDetails.Add(new ConsumerGroupDetail());
    main.BrowseOffset = 42;
    Run(main.ManageConnectionsCommand);
    var dialog = dialogs.View;
    Check(dialog.SelectedConnection.Name == "Active", "opened wrong profile");
    dialog.EditName = "Renamed";
    dialog.EditBootstrapServers = "c.invalid:9092";
    dialog.EditUseSasl = dialog.EditUseSsl = true;
    dialog.EditSaslMechanism = "SCRAM-SHA-256";
    dialog.EditSaslUsername = "tester";
    dialog.EditSaslPassword = " synthetic ";
    dialog.EditSslCaLocation = "test.ca";
    dialog.EditSslCertificateLocation = "test.crt";
    dialog.EditSslKeyLocation = "test.key";
    var originalList = dialog.Connections;
    Run(dialog.AddConnectionCommand);
    Check(dialog.Connections != originalList && dialog.Connections[1].Name == "Renamed", "observable list not replaced");
    Check(main.CurrentConnection == main.Connections[1] && main.CurrentConnection.Name == "Renamed" &&
          main.KafkaBootstrapServer == "c.invalid:9092", "active rename / address did not propagate");
    Check(main.TopicDetail == null && main.ClusterInfo == null && main.ConsumerGroupDetails.Count == 0 &&
          main.BrowseOffset == null, "stale cluster context");
    var saved = Start().CurrentConnection;
    Check(saved.Name == "Renamed" && saved.SslCaLocation == "test.ca" && saved.SslCertificateLocation == "test.crt" &&
          saved.SslKeyLocation == "test.key" && saved.SaslMechanism == "SCRAM-SHA-256" &&
          saved.SaslUsername == "tester" && saved.SaslPassword == " synthetic ", "restart lost profile fields");

    var service = DispatchProxy.Create<IKafkaService, DelayedKafka>();
    var pending = (DelayedKafka)service;
    var testing = new MainWindowViewModel(service, dialogs, new NoLog(), path);
    Run(testing.TestConnectionCommand);
    testing.CurrentConnection = testing.Connections[1];
    testing.KafkaBootstrapServer = "other.invalid:9092";
    Check(!testing.CanChangeConnection && testing.CurrentConnection.Name == "Renamed" &&
          testing.KafkaBootstrapServer == "c.invalid:9092", "in-flight target change");
    var client = new AdminClientConfig();
    pending.Configure(client);
    Check(client.SecurityProtocol == SecurityProtocol.SaslSsl && client.SslKeyLocation == "test.key" &&
          client.SslCaLocation == "test.ca" && client.SslCertificateLocation == "test.crt" &&
          client.SaslMechanism == SaslMechanism.ScramSha256, "saved settings not applied");
    pending.Result.SetResult(true);
    Check(SpinWait.SpinUntil(() => testing.CanChangeConnection, 2000), "did not unlock after test");
    testing.CurrentConnection = testing.Connections[1];
    Check(testing.CurrentConnection.Name == "First" && !testing.ConnectionStatus.Contains("成功"), "stale connection status");

    dialog.EditSslCaLocation = dialog.EditSslCertificateLocation = dialog.EditSslKeyLocation = "";
    Run(dialog.AddConnectionCommand);
    saved = Start().CurrentConnection;
    Check(saved.SslCaLocation == "" && saved.SslCertificateLocation == "" && saved.SslKeyLocation == "", "clear TLS paths");
    dialog.SelectedConnection = dialog.Connections[0];
    dialog.EditName = "Inactive";
    Run(dialog.AddConnectionCommand);
    Check(main.CurrentConnection.Name == "Renamed" && main.Connections[0].Name == "Inactive", "inactive edit changed target");
    Run(dialog.DuplicateConnectionCommand);
    Check(dialog.SelectedConnection == null && !dialog.CanCloseDialog(), "duplicate must be an unsaved draft");
    dialog.EditName = " renamed ";
    var before = File.ReadAllText(path);
    Run(dialog.AddConnectionCommand);
    Check(dialog.Status.Contains("重复") && main.Connections.Count == 2 && File.ReadAllText(path) == before, "duplicate overwrite");
    dialog.EditName = "Copy";
    Run(dialog.AddConnectionCommand);
    Check(main.Connections.Count == 3 && dialog.CanCloseDialog(), "copy failed");
    Run(dialog.CloseCommand);
    Run(main.ManageConnectionsCommand);
    dialog = dialogs.View;
    Check(dialog.SelectedConnection.Name == "Renamed" && dialog.Connections.Count == 3, "close and reopen reverted saves");

    // Force an actual failed commit with a directory at the target path.
    var backup = path + ".backup";
    File.Move(path, backup);
    Directory.CreateDirectory(path);
    dialog.EditName = "Retry";
    Run(dialog.AddConnectionCommand);
    Check(dialog.Status.Contains("失败") && dialog.SelectedConnection.Name == "Renamed" &&
          main.CurrentConnection.Name == "Renamed" && dialog.EditName == "Retry" && !dialog.CanCloseDialog(),
          "failed write changed state or discarded draft");
    Check(!Directory.EnumerateFiles(directory.FullName, "*.tmp").Any(), "leaked temporary file");
    Directory.Delete(path);
    File.Move(backup, path);
    Run(dialog.AddConnectionCommand);
    Check(Start().CurrentConnection.Name == "Retry", "retry did not persist");
    OpenFileDialog.SelectedPath = Path.Combine(directory.FullName, "import.json");
    before = File.ReadAllText(path);
    MessageBox.Answer = MessageBoxResult.Yes;
    foreach (var bad in new[] { "[", "null", "[null]", "[]", "[{}]" })
    {
        File.WriteAllText(OpenFileDialog.SelectedPath, bad);
        Run(dialog.ImportCommand);
        Check(main.Connections.Count == 3 && File.ReadAllText(path) == before, "invalid import changed configuration");
    }

    ConnectionStore.Write(OpenFileDialog.SelectedPath, new[] { first, second });
    MessageBox.Answer = MessageBoxResult.No;
    Run(dialog.ImportCommand);
    Check(main.Connections.Count == 3, "cancelled import");
    MessageBox.Answer = MessageBoxResult.Yes;
    Run(dialog.ImportCommand);
    Check(main.CurrentConnection.Name == "First" && main.Connections.Count == 2, "valid import");
    Run(dialog.DeleteConnectionCommand);
    Check(main.CurrentConnection.Name == "Active" && Start().Connections.Count == 1, "delete selected profile");
    dialog.EditName = "Save and select";
    Run(dialog.SelectAndCloseCommand);
    Check(main.CurrentConnection.Name == "Save and select" && Start().CurrentConnection.Name == "Save and select", "select lost edits");
    main.KafkaBootstrapServer = "manual.invalid:9092";
    Check(main.CurrentConnection == null && main.KafkaBootstrapServer == "manual.invalid:9092", "manual broker inherited identity");

    File.WriteAllText(path, """
        [{"Name":"One","BootstrapServers":"a.invalid:9092"},
         {"Name":" one ","BootstrapServers":"b.invalid:9092"},
         {"Name":"One (2)","BootstrapServers":"c.invalid:9092"},
         {"Name":"One","BootstrapServers":"d.invalid:9092"}]
        """);
    before = File.ReadAllText(path);
    var legacy = Start();
    Check(legacy.Connections.Count == 4 && legacy.Connections[1].Name == "one (3)" &&
          legacy.Connections[2].Name == "One (2)" && legacy.Connections[3].Name == "One (4)" &&
          legacy.Connections[3].BootstrapServers == "d.invalid:9092" && File.ReadAllText(path) == before,
          "legacy duplicate profile loss or silent rewrite");
    Run(legacy.ManageConnectionsCommand);
    Run(dialogs.View.AddConnectionCommand);
    Check(ConnectionStore.Read(path).Count == 4, "repaired profiles not saveable");
    File.WriteAllText(path, """[{"Name":"One","BootstrapServers":"a.invalid:9092","UseSasl":true,"SaslMechanism":"unknown"}]""");
    Check(Start().ConnectionStatus.Contains("SASL"), "invalid SASL mechanism not reported");
    File.WriteAllText(path, "{bad");
    var invalid = Start();
    Run(invalid.ManageConnectionsCommand);
    dialogs.View.EditName = "New";
    dialogs.View.EditBootstrapServers = "new.invalid:9092";
    Run(dialogs.View.AddConnectionCommand);
    Check(File.ReadAllText(path) == "{bad" && invalid.Connections.Count == 0, "overwrote unreadable config");
    Console.WriteLine("Connection checks passed.");
}
finally
{
    directory.Delete(recursive: true);
}

sealed class TestDialogs : IDialogService
{
    public ConnectionConfigDialogViewModel View { get; private set; }
    public void ShowDialog(string name, IDialogParameters parameters, DialogCallback callback)
    {
        if (name != "ConnectionConfigDialogWindow") throw new InvalidOperationException(name);
        View = new ConnectionConfigDialogViewModel();
        DialogUtilities.InitializeListener(View, (IDialogResult result) => { callback.Invoke(result); });
        View.OnDialogOpened(parameters);
    }
}

sealed class NoLog : IAppLogger
{
    public void Info(string message) { }
    public void Warn(string message) { }
    public void Error(string message, Exception exception = null) { }
}

public class DelayedKafka : DispatchProxy
{
    public TaskCompletionSource<bool> Result { get; } = new();
    public Action<AdminClientConfig> Configure { get; private set; }

    protected override object Invoke(MethodInfo method, object[] args)
    {
        if (method.Name != nameof(IKafkaService.TestConnectionAsync))
            throw new InvalidOperationException(method.Name);
        Configure = (Action<AdminClientConfig>)args[1];
        return Result.Task;
    }
}
