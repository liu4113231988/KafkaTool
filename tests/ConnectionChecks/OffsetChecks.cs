using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using KafkaToolWpf.ViewModels;
using KafkaToolWpf.Views;
using Prism.Commands;
using System.Reflection;

namespace KafkaToolWpf.Views
{
    internal static class ResetPreviewDialog
    {
        internal static string Preview;
        internal static bool Confirm(string text)
        {
            Preview = text;
            return false;
        }
    }
}

static class OffsetChecks
{
    static void Check(bool condition, string message)
    {
        if (!condition) throw new Exception(message);
    }

    static void Blocked(Action action)
    {
        try { action(); }
        catch (InvalidOperationException) { return; }
        throw new Exception("unsafe reset was not blocked");
    }

    internal static async Task Run(string path)
    {
        var a = new TopicPartition("new", 0);
        var b = new TopicPartition("old", 2);
        var c = new TopicPartition("other", 1);
        var d = new TopicPartition("other", 2);
        var keys = new[] { a, b, c, d };
        static TopicPartitionOffsetError Row(TopicPartition key, long value, ErrorCode error = ErrorCode.NoError)
            => new(key, value, new Error(error));
        static ListOffsetsResultInfo Info(TopicPartitionOffsetError row) => new() { TopicPartitionOffsetError = row };
        int calls = 0;
        var bounds = await OffsetSnapshot.ReadBoundsAsync(keys, specs =>
        {
            calls++;
            Check(specs.Select(s => s.TopicPartition).SequenceEqual(keys), "bounds not batched");
            if (specs.All(s => s.OffsetSpec is OffsetSpec.EarliestSpec))
                return Task.FromResult(new ListOffsetsResult
                    { ResultInfos = keys.Reverse().Select(k => Info(Row(k, 4))).ToList() });
            Check(specs.All(s => s.OffsetSpec is OffsetSpec.LatestSpec), "not latest");
            throw new ListOffsetsException(new ListOffsetsReport
            {
                Error = new Error(ErrorCode.NoError),
                ResultInfos = new()
                {
                    Info(Row(c, 0, ErrorCode.TopicAuthorizationFailed)), Info(Row(a, Offset.Unset.Value)), Info(Row(b, 25))
                }
            });
        });
        Check(calls == 2 && bounds[b] == new PartitionBounds(4, 25, null), "watermark order/coverage");
        Check(bounds[a].High == null && bounds[a].Error == null && bounds[c].Error != null &&
              bounds[d].Error != null, "unknown, ACL or missing watermark was masked");
        var topic = new TopicInfo { Partitions = bounds.Values.Select(pair => new KafkaToolWpf.Models.PartitionInfo
            { EarliestOffset = pair.Low, LatestOffset = pair.High, WatermarkError = pair.Error }).ToList() };
        Check(topic.OffsetSpanSummary.Contains("1/4") && topic.OffsetSpanSummary.Contains("21"), "false topic total");

        var members = new List<MemberDescription> { new() { ClientId = "app",
            Assignment = new MemberAssignment { TopicPartitions = new() { a, c } } } };
        var rows = OffsetSnapshot.GroupRows("group", members, new[] { Row(b, 12), Row(c, 0, ErrorCode.TopicAuthorizationFailed) });
        Check(rows.Count == 3 && rows[0].ClientId == "app" && rows[0].OffsetStatus.Contains("未提交"),
            "missing assigned-only partition");
        foreach (var row in rows) { row.LogStartOffset = 4; row.LogEndOffset = 25; }
        Check(rows[1].Lag == 13 && rows[2].Lag == null && rows[2].OffsetStatus.Contains("查询失败"),
            "committed-only or error partition lost");
        Check(OffsetDisplay.Summarize(rows.Select(r => r.Lag), "Lag").Contains("1/3"), "false full Lag");
        Blocked(() => OffsetSnapshot.ResetTargets("group", rows));
        rows.RemoveAt(2);
        rows[1].LogEndOffset = null;
        Check(rows[1].Lag == null && rows[1].OffsetStatus == "水位未知", "unknown shown as 0");
        Blocked(() => OffsetSnapshot.ResetTargets("group", rows));
        rows[1].LogEndOffset = 25;
        rows[1].CurrentOffset = 26;
        Check(rows[1].Lag == null && rows[1].OffsetStatus.Contains("超出"), "negative Lag");
        rows[1].CurrentOffset = 2;
        Check(rows[1].Lag == null && rows[1].OffsetStatus.Contains("过期"), "expired position");
        rows[1].CurrentOffset = 25;
        Check(rows[1].Lag == 0, "known zero lost");
        Check(OffsetSnapshot.ResetTargets("group", rows).Single() == rows[1], "uncommitted partition included");
        var consumer = DispatchProxy.Create<IConsumer<Ignore, Ignore>, ScriptedClient>();
        var targets = OffsetSnapshot.ResetTargets("group", rows).Select(r => new TopicPartition(r.Topic, r.Partition)).ToList();
        KafkaService.CommitReset(consumer, targets, "latest", null, null, new Dictionary<TopicPartition, WatermarkOffsets>
            { [a] = new(4, 27), [b] = new(4, 25) });
        var committed = ((ScriptedClient)consumer).Committed.Single();
        Check(committed.TopicPartition == b && committed.Offset.Value == 25, "reset used unconfirmed target or wrong bounds");
        Blocked(() => OffsetSnapshot.VerifyScope("group", rows, new() { rows[1] }));
        var fresh = new ConsumerGroupDetail { GroupId = "group", Topic = "old", Partition = 2, CurrentOffset = 24,
            LogStartOffset = 4, LogEndOffset = 25 };
        Blocked(() => OffsetSnapshot.VerifyScope("group", rows, new() { rows[0], fresh }));
        fresh.CurrentOffset = 25;
        OffsetSnapshot.VerifyScope("group", rows, new() { fresh, rows[0] });

        for (int i = 3; i <= 12; i++) rows.Add(new ConsumerGroupDetail
            { GroupId = "group", Topic = "old", Partition = i, CurrentOffset = 20, LogStartOffset = 3, LogEndOffset = 21 });
        var api = DispatchProxy.Create<IKafkaService, GroupProxy>();
        var stub = (GroupProxy)api;
        var vm = new MainWindowViewModel(api, new BrowserDialogs(), new NoLog(), path)
            { SelectedConsumerGroup = new ConsumerGroupInfo { GroupId = "group" } };
        stub.Rows = Task.FromResult(rows);
        await ((AsyncDelegateCommand)vm.ViewConsumerGroupDetailCommand).Execute();
        Check(vm.LagSummary.Contains("11/12"), "incomplete Lag not labeled by VM");
        await ((AsyncDelegateCommand)vm.ResetConsumerGroupOffsetCommand).Execute();
        Check(ResetPreviewDialog.Preview.Contains("排除  new[0]") && ResetPreviewDialog.Preview.Contains("重置  old[12]"),
            "truncated or misleading preview");
        stub.Rows = Task.FromException<List<ConsumerGroupDetail>>(new Exception("denied"));
        await ((AsyncDelegateCommand)vm.ViewConsumerGroupDetailCommand).Execute();
        Check(vm.ConsumerGroupDetails.Count == 0 && !vm.LagSummary.Contains("11/12") &&
            vm.ConsumerGroupStatus.Contains("失败"), "stale reset scope after a failed reload");
        Console.WriteLine("Offset bounds, group coverage, Lag states and reset preview checks passed.");
    }
}

public class GroupProxy : DispatchProxy
{
    public Task<List<ConsumerGroupDetail>> Rows;
    protected override object Invoke(MethodInfo method, object[] args) =>
        method.Name == "GetConsumerGroupDetailsAsync" ? Rows : throw new Exception("unexpected " + method.Name);
}
