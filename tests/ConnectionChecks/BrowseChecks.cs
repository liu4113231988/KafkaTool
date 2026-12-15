using Confluent.Kafka;
using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using KafkaToolWpf.ViewModels;
using Prism.Dialogs;
using System.Reflection;
using System.Text.Json;
using System.Windows;

static class BrowseChecks
{
    static void Check(bool condition, string message)
    {
        if (!condition) throw new Exception(message);
    }

    static void Reject<T>(Action operation) where T : Exception
    {
        try { operation(); }
        catch (T) { return; }
        throw new Exception($"Expected {typeof(T).Name}");
    }

    public static void Run(string path)
    {
        var config = new KafkaService().BuildBrowseConfig("test.invalid:9092", "real-group", c =>
        {
            c.EnableAutoCommit = true;
            c.SecurityProtocol = SecurityProtocol.Ssl;
            c.SslCaLocation = "example.ca";
        });
        Check(config.EnableAutoCommit == false && config.EnableAutoOffsetStore == false &&
              config.AllowAutoCreateTopics == false && config.AutoOffsetReset == AutoOffsetReset.Error &&
              config.SecurityProtocol == SecurityProtocol.Ssl && config.SslCaLocation == "example.ca" &&
              config.EnablePartitionEof == true, "unsafe browse config");

        var a = new TopicPartition("logs", 0);
        var b = new TopicPartition("logs", 1);
        var targets = new List<TopicPartition> { a, b };
        var client = DispatchProxy.Create<IConsumer<string, string>, ScriptedClient>();
        var stub = (ScriptedClient)client;
        var headers = new Headers { { "h", new byte[] { 65 } }, { "h", null }, { "bin", new byte[] { 255 } } };
        var record = new ConsumeResult<string, string> { Topic = b.Topic, Partition = b.Partition, Offset = 17,
            Message = new Message<string, string> { Headers = headers, Value = null, Key = null } };
        stub.Polls.Enqueue(new ConsumeResult<string, string> { Topic = a.Topic, Partition = a.Partition, IsPartitionEOF = true });
        stub.Polls.Enqueue(record);
        stub.Polls.Enqueue(new ConsumeResult<string, string> { Topic = b.Topic, Partition = b.Partition, IsPartitionEOF = true });
        var page = KafkaService.ReadPage(client, targets, 12, null, 3);
        Check(stub.Assigned.Count == 2 && stub.Assigned.All(p => p.Offset.Value == 12) &&
              page.Count == 1 && page[0].Offset == 17, "common start or early EOF");
        var msg = page.Single();
        Check(msg.Value == null && msg.Key == null && !msg.CanCopyToProducer && msg.HeaderEntries.Count == 3 &&
              msg.FormattedHeaders == "h=A; h=(null); bin=base64:/w==" && msg.Headers == null, "lossy headers/nulls");
        using var exported = JsonDocument.Parse(JsonSerializer.Serialize(msg));
        Check(exported.RootElement.GetProperty("HeaderEntries")[1].GetProperty("Value").ValueKind == JsonValueKind.Null,
            "lost null header in JSON");
        var other = new MessageRecord { Topic = "logs", Partition = 0, Offset = 18, Value = "filtered" };
        var dialog = new BrowseMessageDialogViewModel();
        dialog.OnDialogOpened(new DialogParameters { { "topic", "logs" }, { "messages", new List<MessageRecord> { msg, other } } });
        dialog.FilterText = "filtered";
        Check(dialog.SelectedMessage == other, "hidden selection retained");
        var export = Path.Combine(Path.GetDirectoryName(path), "results.json");
        dialog.SaveExport(export);
        using (var data = JsonDocument.Parse(File.ReadAllText(export)))
            Check(data.RootElement.GetArrayLength() == 1 && data.RootElement[0].GetProperty("Value").GetString() == "filtered",
                "export includes filtered-out rows");
        Reject<IOException>(() => dialog.SaveExport(Path.GetDirectoryName(path)));
        Check(!Directory.EnumerateFiles(Path.GetDirectoryName(path), "*.tmp").Any(), "leaked export file");
        dialog.FilterText = "missing";
        Check(dialog.SelectedMessage == null, "empty filter has stale selection");

        stub.Resolved = new() { new(a, Offset.End), new(b, 17) };
        stub.Polls.Enqueue(record);
        KafkaService.ReadPage(client, targets, null, DateTime.Now, 1);
        Check(stub.Assigned.Single().TopicPartition == b && stub.Assigned.Single().Offset.Value == 17, "timestamp targets");
        stub.Resolved = new() { new(a, Offset.End), new(b, Offset.End) };
        Check(KafkaService.ReadPage(client, targets, null, DateTime.Now, 1).Count == 0, "future time read");
        stub.Resolved.RemoveAt(0);
        Reject<InvalidOperationException>(() => KafkaService.ReadPage(client, targets, null, DateTime.Now, 1));
        stub.Polls.Enqueue(record);
        stub.Polls.Enqueue(new ConsumeException(new ConsumeResult<byte[], byte[]>(), new Error(ErrorCode.Local_Fail)));
        Reject<ConsumeException>(() => KafkaService.ReadPage(client, targets, null, null, 2));
        Check(stub.Assigned.All(p => p.Offset == Offset.Beginning), "stored group positions reused");
        stub.Polls.Enqueue(null);
        Reject<TimeoutException>(() => KafkaService.ReadPage(client, targets, null, null, 2));

        var reset = DispatchProxy.Create<IConsumer<Ignore, Ignore>, ScriptedClient>();
        var broker = (ScriptedClient)reset;
        broker.Resolved = new() { new(a, 12), new(b, Offset.Unset) };
        Reject<InvalidOperationException>(() => KafkaService.CommitReset(reset, targets, "timestamp", null, DateTime.Now));
        broker.Resolved.RemoveAt(1);
        Reject<InvalidOperationException>(() => KafkaService.CommitReset(reset, targets, "timestamp", null, DateTime.Now));
        Reject<ArgumentException>(() => KafkaService.CommitReset(reset, targets, "specific", null, null));
        Reject<InvalidOperationException>(() => KafkaService.CommitReset(reset, targets, "specific", 1, null));
        Check(broker.Committed == null, "partial commit on preflight failure");
        broker.Resolved.Add(new(b, Offset.End));
        KafkaService.CommitReset(reset, targets, "timestamp", null, DateTime.Now);
        Check(broker.Committed.Select(t => t.Offset.Value).SequenceEqual(new long[] { 12, 30 }), "invalid timestamp end");

        var api = DispatchProxy.Create<IKafkaService, ScriptedClient>();
        var service = (ScriptedClient)api;
        var dialogs = new BrowserDialogs();
        var main = new MainWindowViewModel(api, dialogs, new NoLog(), path) { BrowseTopic = "logs", BrowseCount = 1 };
        void Read(bool next = false)
        {
            (next ? main.ContinueBrowseMessagesCommand : main.BrowseMessagesCommand).Execute(null);
            Check(SpinWait.SpinUntil(() => !main.IsBrowsing && main.CanChangeConnection, 2000), "browse guard not released");
        }
        Read();
        Read(true);
        Check(service.Reads.Count == 1, "inferred a partition from a one-row all-partition page");
        main.BrowsePartition = 0;
        main.BrowseOffset = 10;
        Read();
        Read(true);
        Check(service.Reads.Last() == 19 && main.BrowseOffset == 19, "continuation did not advance by observed offset");
        main.BrowseTopic = "other";
        Read(true);
        Check(service.Reads.Count == 3 && main.BrowseTopic == "other", "continuation replaced a new query");
        main.BrowseTopic = "logs";
        main.BrowseByTimestamp = true;
        main.BrowseTimeText = "1.00:00:00";
        Read();
        Check(service.Reads.Count == 3, "time input crossed calendar day");
        main.BrowseByTimestamp = false;
        main.BrowsePartition = -1;
        Read();
        Check(service.Reads.Count == 3, "accepted invalid partition");
        main.BrowsePartition = 0;
        main.BrowseCountText = "1001";
        Read();
        main.BrowseCountText = "bad";
        Read();
        main.BrowseCountText = "20";
        main.BrowseOffsetText = "bad";
        Read();
        Check(service.Reads.Count == 3, "out-of-range or stale numeric input accepted");
        main.ResetOffsetValue = 123;
        main.ResetOffsetValueText = "bad";
        Check(main.ResetOffsetValue < 0, "stale valid reset value retained");
        Console.WriteLine("Browse, continuation and reset checks passed.");
    }
}

sealed class BrowserDialogs : IDialogService
{
    public void ShowDialog(string name, IDialogParameters parameters, DialogCallback callback)
    {
        if (name != "BrowseMessageDialogWindow") throw new InvalidOperationException(name);
        callback.Invoke(new DialogResult(ButtonResult.Cancel));
    }
}

// Every unexpected call, including Subscribe and implicit commit operations, fails the test.
public class ScriptedClient : DispatchProxy
{
    public List<TopicPartitionOffset> Assigned, Committed, Resolved;
    public Queue<object> Polls = new();
    public List<long?> Reads = new();

    protected override object Invoke(MethodInfo method, object[] args)
    {
        switch (method.Name)
        {
            case "Assign": Assigned = ((IEnumerable<TopicPartitionOffset>)args[0]).ToList(); return null;
            case "Consume":
                var entry = Polls.Dequeue();
                if (entry is Exception error) throw error;
                return entry;
            case "OffsetsForTimes": return Resolved;
            case "QueryWatermarkOffsets": return new WatermarkOffsets(5, 30);
            case "Commit": Committed = ((IEnumerable<TopicPartitionOffset>)args[0]).ToList(); return null;
            case "BrowseMessagesAsync":
                Reads.Add((long?)args[3]);
                return Task.FromResult(new List<MessageRecord>
                {
                    new() { Topic = (string)args[1], Partition = 0, Offset = Math.Max(18, (long?)args[3] ?? 0) }
                });
            default: throw new InvalidOperationException(method.Name);
        }
    }
}
