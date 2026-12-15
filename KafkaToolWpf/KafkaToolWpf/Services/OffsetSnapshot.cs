using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaToolWpf.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace KafkaToolWpf.Services
{
    internal sealed record PartitionBounds(long? Low, long? High, string Error);

    internal static class OffsetSnapshot
    {
        private sealed record Reading(long? Value, string Error);

        // ListOffsets accepts one spec per partition. Do not pair results by list index:
        // the broker can return a different order, or partial results on error.
        internal static async Task<Dictionary<TopicPartition, PartitionBounds>> ReadBoundsAsync(
            IEnumerable<TopicPartition> partitions,
            Func<List<TopicPartitionOffsetSpec>, Task<ListOffsetsResult>> query)
        {
            var keys = partitions.Distinct().ToList();
            if (keys.Count == 0) return new();

            async Task<Dictionary<TopicPartition, Reading>> Fetch(OffsetSpec spec)
            {
                List<ListOffsetsResultInfo> infos;
                try
                {
                    var result = await query(keys.Select(key => new TopicPartitionOffsetSpec
                        { TopicPartition = key, OffsetSpec = spec }).ToList()).ConfigureAwait(false);
                    infos = result.ResultInfos;
                }
                catch (ListOffsetsException ex) when (ex.Result?.ResultInfos?.Any(
                    info => info.TopicPartitionOffsetError.Error.IsError) == true)
                {
                    infos = ex.Result.ResultInfos;
                }
                catch (KafkaException ex)
                {
                    return keys.ToDictionary(k => k, _ => new Reading(null, ex.Error.Code.ToString()));
                }

                var values = keys.ToDictionary(k => k, _ => new Reading(null, "响应缺失"));
                var seen = new HashSet<TopicPartition>();
                foreach (var info in infos ?? new())
                {
                    var row = info?.TopicPartitionOffsetError;
                    if (row == null || !values.ContainsKey(row.TopicPartition))
                        throw new InvalidOperationException("水位查询返回了意外分区。");
                    values[row.TopicPartition] = !seen.Add(row.TopicPartition) ? new(null, "重复分区") :
                        row.Error.IsError ? new(null, row.Error.Code.ToString()) :
                        new(row.Offset.Value >= 0 ? row.Offset.Value : null, null);
                }
                return values;
            }

            var batches = await Task.WhenAll(Fetch(OffsetSpec.Earliest()), Fetch(OffsetSpec.Latest()))
                .ConfigureAwait(false);
            return keys.ToDictionary(k => k, k =>
            {
                var start = batches[0][k];
                var end = batches[1][k];
                return new PartitionBounds(start.Value, end.Value, start.Error ?? end.Error);
            });
        }

        internal static List<ConsumerGroupDetail> GroupRows(string groupId,
            IEnumerable<Confluent.Kafka.Admin.MemberDescription> members,
            IEnumerable<TopicPartitionOffsetError> offsets)
        {
            var rows = new Dictionary<TopicPartition, ConsumerGroupDetail>();
            ConsumerGroupDetail Get(TopicPartition key)
            {
                if (string.IsNullOrEmpty(key.Topic) || key.Partition.Value < 0)
                    throw new InvalidOperationException("消费组返回了无效的分区。");
                if (!rows.TryGetValue(key, out var row))
                    rows.Add(key, row = new ConsumerGroupDetail
                        { GroupId = groupId, Topic = key.Topic, Partition = key.Partition.Value });
                return row;
            }

            foreach (var member in members)
            {
                foreach (var key in member.Assignment?.TopicPartitions ??
                    throw new InvalidOperationException("成员分配信息不完整，请重新加载。"))
                {
                    var row = Get(key);
                    row.ClientId = member.ClientId;
                    row.Host = member.Host;
                }
            }
            // A successful group-wide OffsetFetch omits assignments without a commit.
            var seen = new HashSet<TopicPartition>();
            foreach (var offset in offsets)
            {
                var row = Get(offset.TopicPartition);
                if (!seen.Add(offset.TopicPartition))
                    throw new InvalidOperationException("消费位点查询返回了重复分区。");
                if (offset.Error.IsError) row.CommitError = offset.Error.Code.ToString();
                else if (offset.Offset != Offset.Unset) row.CurrentOffset = offset.Offset.Value;
            }
            return rows.Values.OrderBy(r => r.Topic, StringComparer.Ordinal).ThenBy(r => r.Partition).ToList();
        }

        // The only intentional exclusions are known uncommitted assignments. Never
        // create their first commit as a side effect of expanding the Lag view.
        internal static List<ConsumerGroupDetail> ResetTargets(string groupId, List<ConsumerGroupDetail> details)
        {
            if (string.IsNullOrWhiteSpace(groupId) || details == null || details.Count == 0 ||
                details.Any(d => d == null || d.GroupId != groupId || string.IsNullOrWhiteSpace(d.Topic) || d.Partition < 0))
                throw new ArgumentException("消费者组或分区列表不匹配。");
            if (details.Select(d => (d.Topic, d.Partition)).Distinct().Count() != details.Count)
                throw new ArgumentException("重置列表中存在重复分区。");
            var invalid = details.FirstOrDefault(d => d.CommitError != null || d.CurrentOffset < 0 || !d.HasValidBounds);
            if (invalid != null)
                throw new InvalidOperationException($"{invalid.TopicPartitionText}：{invalid.OffsetStatus}，无法核实重置范围，请重新加载。");
            var targets = details.Where(d => d.CurrentOffset.HasValue).ToList();
            if (targets.Count == 0) throw new InvalidOperationException("没有已提交位点的分区，未执行重置。");
            return targets;
        }

        internal static void VerifyScope(string groupId, List<ConsumerGroupDetail> preview, List<ConsumerGroupDetail> fresh)
        {
            ResetTargets(groupId, fresh);
            var current = fresh.ToDictionary(d => (d.Topic, d.Partition), d => d.CurrentOffset);
            if (preview.Count != fresh.Count || preview.Any(d =>
                !current.TryGetValue((d.Topic, d.Partition), out var value) || value != d.CurrentOffset))
                throw new InvalidOperationException("分区范围或已提交位点已变化，未提交，请重新查看 Lag 并确认。");
        }
    }
}
