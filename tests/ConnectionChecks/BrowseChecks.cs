using Confluent.Kafka;
using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using KafkaToolWpf.ViewModels;
using Prism.Dialogs;
using Prism.Commands;
using System.Reflection;
using System.Runtime.InteropServices;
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
        string clipboard = null;
        var clipboardBusy = false;
        var results = new BrowseResultsViewModel(_ => throw new Exception("tombstone loaded into producer"), text =>
        {
            if (clipboardBusy) throw new ExternalException("test locked clipboard");
            clipboard = text;
        });
        results.DisplayPage("logs", "first page", new[] { msg, other });
        results.CopyToProducerCommand.Execute();
        Check(results.Status.Contains("无法无损"), "tombstone producer copy not explained");
        results.CopyMessageCommand.Execute();
        using (var data = JsonDocument.Parse(clipboard))
        {
            var copy = data.RootElement;
            var rawHeaders = copy.GetProperty("HeaderEntries");
            Check(copy.GetProperty("Topic").GetString() == "logs" && copy.GetProperty("Partition").GetInt32() == 1 &&
                  copy.GetProperty("Offset").GetInt64() == 17 && copy.GetProperty("Timestamp").GetInt64() == msg.Timestamp &&
                  copy.GetProperty("Key").ValueKind == JsonValueKind.Null && copy.GetProperty("Value").ValueKind == JsonValueKind.Null &&
                  rawHeaders.GetArrayLength() == 3 && rawHeaders[0].GetProperty("Key").GetString() == "h" &&
                  rawHeaders[1].GetProperty("Key").GetString() == "h" && rawHeaders[1].GetProperty("Value").ValueKind == JsonValueKind.Null &&
                  rawHeaders[2].GetProperty("Value").GetString() == "/w==", "clipboard lost metadata, null or raw repeated headers");
        }
        clipboardBusy = true;
        results.CopyMessageCommand.Execute();
        Check(results.Status.Contains("剪贴板") && results.Status.Contains("重试"), "clipboard failure not shown");
        clipboardBusy = false;
        results.FilterText = "filtered";
        Check(results.SelectedMessage == other && results.PageCountText == "显示 1 / 2 条", "hidden selection retained or count wrong");
        var export = Path.Combine(Path.GetDirectoryName(path), "results.json");
        results.SaveExport(export);
        using (var data = JsonDocument.Parse(File.ReadAllText(export)))
            Check(data.RootElement.GetArrayLength() == 1 && data.RootElement[0].GetProperty("Value").GetString() == "filtered",
                "export includes filtered-out rows");
        Reject<IOException>(() => results.SaveExport(Path.GetDirectoryName(path)));
        Check(!Directory.EnumerateFiles(Path.GetDirectoryName(path), "*.tmp").Any(), "leaked export file");
        results.FilterText = "missing";
        results.SelectedMessage = msg;
        clipboard = null;
        results.CopyMessageCommand.Execute();
        Check(results.SelectedMessage == null && results.ShowEmptyList && clipboard == null &&
              !results.ExportCommand.CanExecute() && !results.CopyToProducerCommand.CanExecute(),
              "empty filter allowed a stale selection or action");

        var jsonMessage = new MessageRecord { Topic = "logs", Value = "{\"设备\":{\"values\":[1,2]},\"note\":null}" };
        var arrayMessage = new MessageRecord { Topic = "logs", Value = "[true,{\"x\":2}]" };
        var literalNull = new MessageRecord { Topic = "logs", Value = "null" };
        results.FilterText = null;
        results.DisplayPage("logs", "json page", new[] { jsonMessage, arrayMessage, literalNull, msg, other });
        results.CopyFormattedJsonCommand.Execute();
        using (var data = JsonDocument.Parse(clipboard))
            Check(clipboard.Contains("\n  \"设备\"") && clipboard.Contains("\n    \"values\"") &&
                  data.RootElement.GetProperty("设备").GetProperty("values")[1].GetInt32() == 2 &&
                  !data.RootElement.TryGetProperty("Topic", out _), "copy did not format standalone JSON body");
        Check(jsonMessage.Value == "{\"设备\":{\"values\":[1,2]},\"note\":null}", "formatted copy changed stored message");
        results.SelectedMessage = arrayMessage;
        results.CopyFormattedJsonCommand.Execute();
        Check(clipboard.Replace("\r\n", "\n").StartsWith("[\n  true,", StringComparison.Ordinal) && results.Status.Contains("已复制"), "JSON array not formatted");
        results.SelectedMessage = literalNull;
        results.CopyFormattedJsonCommand.Execute();
        Check(clipboard == "null", "valid JSON literal null was rejected");
        results.SelectedMessage = msg;
        results.CopyFormattedJsonCommand.Execute();
        Check(clipboard == "null" && results.Status.Contains("为空"), "null message body overwrote clipboard");
        results.SelectedMessage = other;
        results.CopyFormattedJsonCommand.Execute();
        Check(clipboard == "null" && results.Status.Contains("不是有效"), "invalid JSON overwrote clipboard");
        results.SelectedMessage = jsonMessage;
        clipboardBusy = true;
        results.CopyFormattedJsonCommand.Execute();
        Check(clipboard == "null" && results.Status.Contains("剪贴板"), "formatted copy hid clipboard failure");
        clipboardBusy = false;
        results.FilterText = "no row matches";
        results.CopyFormattedJsonCommand.Execute();
        Check(!results.CopyFormattedJsonCommand.CanExecute() && clipboard == "null", "formatted copy used a hidden row");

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
        var promptsBefore = MessageBox.Calls;
        var main = new MainWindowViewModel(api, dialogs, new NoLog(), path, text => clipboard = text)
            { BrowseTopic = "logs", BrowseCount = 1, SelectedTabIndex = 3 };
        void Read(bool next = false)
        {
            var command = (AsyncDelegateCommand)(next ? main.ContinueBrowseMessagesCommand : main.BrowseMessagesCommand);
            command.Execute().GetAwaiter().GetResult();
            Check(!main.IsBrowsing && main.CanChangeConnection, "browse guard not released");
        }
        Read();
        Check(main.BrowseResults.Messages.Single().Offset == 18 && main.BrowseResults.PageScope.Contains("全部分区"),
            "read did not publish inline results at the correct scope");
        Read(true);
        Check(service.Reads.Count == 1 && !main.CanContinueBrowse, "inferred a partition from a one-row all-partition page");
        main.BrowsePartition = 0;
        main.BrowseOffset = 10;
        Read();
        var firstPage = main.BrowseResults.Messages.Single();
        Check(main.CanContinueBrowse && main.BrowseResults.PageScope.Contains("从偏移 10"), "single-partition page has no cursor");
        Read(true);
        var current = main.BrowseResults.Messages.Single();
        Check(service.Reads.Last() == 19 && main.BrowseOffset == 19 && current.Offset == 19 && current != firstPage &&
              main.BrowseResults.PageScope.Contains("从偏移 19") && main.BrowseResults.Status.Contains("替换"),
              "continuation did not replace the page at the next observed offset");
        service.NextRead = Task.FromException<List<MessageRecord>>(new InvalidOperationException("synthetic access denied"));
        Read(true);
        Check(main.BrowseResults.Messages.Single() == current && main.BrowseResults.Status.Contains("access denied") &&
              main.BrowseResults.Status.Contains("仍显示") && main.BrowseOffset == 19 && main.CanContinueBrowse,
              "failed continuation changed the page or cursor");
        service.NextRead = Task.FromResult(new List<MessageRecord>());
        Read(true);
        Check(main.BrowseResults.Messages.Single() == current && main.BrowseResults.Status.Contains("保留当前页") &&
              main.BrowseOffset == 19 && main.CanContinueBrowse, "empty continuation changed the page or cursor");
        main.BrowseTopic = "other";
        Read(true);
        Check(service.Reads.Count == 5 && main.BrowseResults.PageScope.Contains("Topic: logs") && !main.CanContinueBrowse,
            "current result displayed under changed inputs or a stale continuation executed");
        main.BrowseTopic = "logs";
        main.BrowseByTimestamp = true;
        main.BrowseTimestamp = null;
        Read();
        Check(main.BrowseResults.Status.Contains("请选择") && service.Reads.Count == 5, "empty date reached service");
        main.BrowseTimestamp = DateTime.Today;
        main.BrowseTimeText = "1.00:00:00";
        Read();
        Check(service.Reads.Count == 5 && main.BrowseResults.Status.Contains("格式无效"), "invalid time reached service or was not shown");
        main.BrowseTimeText = "12:45";
        Read();
        Check(service.Reads.Count == 6 && main.BrowseResults.PageScope.Contains("12:45") &&
              main.BrowseResults.Messages.Count == 1 && !main.CanContinueBrowse, "time query did not publish inline");
        main.BrowseByTimestamp = false;
        main.BrowsePartition = -1;
        Read();
        Check(service.Reads.Count == 6, "accepted invalid partition");
        main.BrowsePartition = 0;
        main.BrowseCountText = "1001";
        Read();
        main.BrowseCountText = "bad";
        Read();
        main.BrowseCountText = "20";
        main.BrowseOffsetText = "bad";
        Read();
        Check(service.Reads.Count == 6, "out-of-range or stale numeric input accepted");

        main.BrowseOffset = 0;
        var pending = new TaskCompletionSource<List<MessageRecord>>(TaskCreationOptions.RunContinuationsAsynchronously);
        service.NextRead = pending.Task;
        var endpoint = main.KafkaBootstrapServer;
        var readTask = ((AsyncDelegateCommand)main.BrowseMessagesCommand).Execute();
        Check(main.IsBrowsing && !main.CanChangeConnection && !main.BrowseResults.CopyMessageCommand.CanExecute(),
            "busy read allowed a new target or copying a stale selection");
        main.KafkaBootstrapServer = "different.invalid:9092";
        Check(main.KafkaBootstrapServer == endpoint, "read changed connection during an operation");
        // UI disables the form while reading, but programmatic changes must not publish a stale page either.
        main.BrowseTopic = "changed-during-read";
        pending.SetResult(new() { new MessageRecord { Topic = "logs", Partition = 0, Offset = 18 } });
        readTask.GetAwaiter().GetResult();
        Check(!main.IsBrowsing && main.CanChangeConnection, "async read did not finish");
        Check(main.BrowseResults.Messages.Count == 0 && main.BrowseResults.Status.Contains("已变化"),
            "old results replaced a newer query");

        main.BrowseTopic = "logs";
        service.NextRead = Task.FromResult(new List<MessageRecord>());
        Read();
        Check(main.BrowseResults.ShowEmptyList && main.BrowseResults.SelectedMessage == null &&
              main.BrowseResults.Status.Contains("未读到消息"), "new empty read left old rows");
        service.NextRead = Task.FromException<List<MessageRecord>>(new TimeoutException("synthetic timeout"));
        Read();
        Check(main.BrowseResults.ShowEmptyList && main.BrowseResults.Status.Contains("synthetic timeout"),
            "new failed read did not report inline");
        Read();
        var selected = main.BrowseResults.SelectedMessage;
        main.BrowseResults.CopyMessageCommand.Execute();
        Check(clipboard != null && clipboard.Contains("test body") && main.SelectedTabIndex == 3,
            "copy to clipboard unexpectedly navigated, or omitted content");
        main.BrowseResults.CopyToProducerCommand.Execute();
        Check(main.ProducerTopic == "logs" && main.ProducerPartition == 0 && main.ProducerMessage == "test body" &&
              main.ProducerKey == "selected" && main.SelectedTabIndex == 0,
              "copy to producer did not load draft or attempted sending");
        main.BrowseResults.FilterText = "test body";
        main.KafkaBootstrapServer = "other.invalid:9092";
        main.BrowseResults.SelectedMessage = selected;
        clipboard = null;
        main.BrowseResults.CopyMessageCommand.Execute();
        Check(main.BrowseResults.Messages.Count == 0 && main.BrowseResults.SelectedMessage == null &&
              main.BrowseResults.FilterText == null && !main.CanContinueBrowse && clipboard == null &&
              !main.BrowseResults.ExportCommand.CanExecute() && !main.BrowseResults.CopyToProducerCommand.CanExecute(),
              "changed cluster retained stale page, filter, copy or export");
        Check(dialogs.Calls == 0 && MessageBox.Calls == promptsBefore,
            "inline browse or clipboard action opened a dialog");
        main.ResetOffsetValue = 123;
        main.ResetOffsetValueText = "bad";
        Check(main.ResetOffsetValue < 0, "stale valid reset value retained");
        Console.WriteLine("Inline browse, clipboard, continuation and reset checks passed.");
    }
}

sealed class BrowserDialogs : IDialogService
{
    public int Calls { get; private set; }
    public void ShowDialog(string name, IDialogParameters parameters, DialogCallback callback)
    {
        Calls++;
        throw new InvalidOperationException($"Unexpected dialog: {name}");
    }
}

// Every unexpected call, including Subscribe and implicit commit operations, fails the test.
public class ScriptedClient : DispatchProxy
{
    public List<TopicPartitionOffset> Assigned, Committed, Resolved;
    public Queue<object> Polls = new();
    public List<long?> Reads = new();
    public Task<List<MessageRecord>> NextRead;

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
            case "ConsumeFromTimestampAsync":
                var offset = method.Name == "BrowseMessagesAsync" ? (long?)args[3] : null;
                Reads.Add(offset);
                if (NextRead != null)
                {
                    var result = NextRead;
                    NextRead = null;
                    return result;
                }
                return Task.FromResult(new List<MessageRecord>
                {
                    new() { Topic = (string)args[1], Partition = 0, Offset = Math.Max(18, offset ?? 0),
                            Key = "selected", Value = "test body" }
                });
            default: throw new InvalidOperationException(method.Name);
        }
    }
}
