using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaToolWpf.Models;
using System;
using System.Collections.Generic;
using System.Linq;
using System.Threading.Tasks;

namespace KafkaToolWpf.Services
{
    public class KafkaService : IKafkaService
    {
        private static void CopyClientConfigValues(ClientConfig source, ClientConfig target)
        {
            foreach (var entry in source)
            {
                target.Set(entry.Key, entry.Value);
            }
        }

        private ConsumerConfig BuildConsumerConfigFromAdmin(AdminClientConfig adminConfig, string groupId,
            Action<ConsumerConfig> configAction = null)
        {
            var config = BuildConsumerConfig(adminConfig.BootstrapServers, groupId);
            CopyClientConfigValues(adminConfig, config);
            configAction?.Invoke(config);
            return config;
        }

        private AdminClientConfig BuildAdminConfig(string bootstrapServers, Action<AdminClientConfig> configAction = null)
        {
            var config = new AdminClientConfig { BootstrapServers = bootstrapServers };
            configAction?.Invoke(config);
            return config;
        }

        private ProducerConfig BuildProducerConfig(string bootstrapServers, Action<ProducerConfig> configAction = null)
        {
            var config = new ProducerConfig
            {
                BootstrapServers = bootstrapServers,
                MessageTimeoutMs = 10000
            };
            configAction?.Invoke(config);
            return config;
        }

        private ConsumerConfig BuildConsumerConfig(string bootstrapServers, string groupId, Action<ConsumerConfig> configAction = null)
        {
            var config = new ConsumerConfig
            {
                BootstrapServers = bootstrapServers,
                GroupId = groupId ?? $"kafka-tool-{Guid.NewGuid():N}",
                AutoOffsetReset = AutoOffsetReset.Earliest,
                EnableAutoCommit = true,
                SessionTimeoutMs = 6000,
            };
            configAction?.Invoke(config);
            return config;
        }

        public Task<ClusterInfo> GetClusterInfoAsync(string bootstrapServers, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();
            var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));
            var clusterDescription = adminClient.DescribeClusterAsync(new DescribeClusterOptions()).GetAwaiter().GetResult();

            var cluster = new ClusterInfo
            {
                ClusterId = clusterDescription.ClusterId ?? metadata.OriginatingBrokerName,
                ControllerId = metadata.OriginatingBrokerId,
                Brokers = metadata.Brokers.Select(b => new BrokerInfo
                {
                    BrokerId = b.BrokerId,
                    Host = b.Host,
                    Port = b.Port
                }).ToList(),
                TopicCount = metadata.Topics.Count
            };

            return Task.FromResult(cluster);
        }

        public Task<List<TopicInfo>> GetTopicListAsync(string bootstrapServers, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();
            var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));

            var topics = metadata.Topics
                .Where(t => t.Error.Code == ErrorCode.NoError && !t.Topic.StartsWith("__"))
                .Select(t =>
                {
                    var partitions = t.Partitions.Select(p => new Models.PartitionInfo
                    {
                        PartitionId = p.PartitionId,
                        Leader = p.Leader,
                        Replicas = p.Replicas.ToList(),
                        InSyncReplicas = p.InSyncReplicas.ToList()
                    }).ToList();

                    return new TopicInfo
                    {
                        TopicName = t.Topic,
                        PartitionCount = partitions.Count,
                        ReplicationFactor = partitions.Count > 0 ? (short)partitions[0].Replicas.Count : (short)0,
                        Partitions = partitions
                    };
                }).ToList();

            return Task.FromResult(topics);
        }

        public async Task<TopicInfo> GetTopicDetailAsync(string bootstrapServers, string topicName, Action<AdminClientConfig> configAction = null)
        {
            var adminConfig = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(adminConfig).Build();

            var metadata = adminClient.GetMetadata(topicName, TimeSpan.FromSeconds(10));
            var topic = metadata.Topics.FirstOrDefault(t => t.Topic == topicName);
            if (topic == null)
                throw new Exception($"Topic '{topicName}' not found.");

            // Get topic configs - skip config describe if not supported
            var configDict = new Dictionary<string, string>();
            try
            {
                var configResources = new ConfigResource[] 
                { 
                    new ConfigResource { Type = ResourceType.Topic, Name = topicName } 
                };
                var configResult = await adminClient.DescribeConfigsAsync(configResources, null);
                // configResult is a collection of DescribeConfigsResult
                foreach (var result in configResult)
                {
                    foreach (var entry in result.Entries)
                    {
                        configDict[entry.Key] = entry.Value.Value;
                    }
                }
            }
            catch { /* Config API may not be available */ }

            // Reuse the same security settings so topic detail works for SASL/SSL clusters too.
            var consumerConfig = BuildConsumerConfigFromAdmin(adminConfig, $"kafka-topic-detail-{Guid.NewGuid():N}", cfg =>
            {
                cfg.EnableAutoCommit = false;
                cfg.AutoOffsetReset = AutoOffsetReset.Earliest;
            });

            using var consumer = new ConsumerBuilder<Ignore, Ignore>(consumerConfig).Build();

            var partitions = topic.Partitions.Select(p =>
            {
                long? earliest = null, latest = null;
                try
                {
                    var tp = new TopicPartition(topicName, p.PartitionId);
                    var watermarks = consumer.GetWatermarkOffsets(tp);
                    earliest = watermarks.Low;
                    latest = watermarks.High;
                }
                catch { }

                return new Models.PartitionInfo
                {
                    PartitionId = p.PartitionId,
                    Leader = p.Leader,
                    Replicas = p.Replicas.ToList(),
                    InSyncReplicas = p.InSyncReplicas.ToList(),
                    EarliestOffset = earliest,
                    LatestOffset = latest
                };
            }).ToList();

            consumer.Close();

            return new TopicInfo
            {
                TopicName = topicName,
                PartitionCount = partitions.Count,
                ReplicationFactor = partitions.Count > 0 ? (short)partitions[0].Replicas.Count : (short)0,
                Partitions = partitions,
                Configs = configDict
            };
        }

        public async Task<bool> CreateTopicAsync(string bootstrapServers, string topicName, int numPartitions,
            short replicationFactor, Dictionary<string, string> configs = null, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();

            var topicConfig = new Dictionary<string, string>();
            if (configs != null)
            {
                foreach (var kv in configs)
                    topicConfig[kv.Key] = kv.Value;
            }

            var topicSpec = new TopicSpecification
            {
                Name = topicName,
                NumPartitions = numPartitions,
                ReplicationFactor = replicationFactor,
                Configs = topicConfig
            };

            await adminClient.CreateTopicsAsync(new[] { topicSpec }, null);
            return true;
        }

        public async Task<bool> UpdateTopicConfigsAsync(string bootstrapServers, string topicName,
            Dictionary<string, string> configs, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();

            var topicConfigs = configs?
                .Where(kv => !string.IsNullOrWhiteSpace(kv.Key))
                .Select(kv => new ConfigEntry
                {
                    Name = kv.Key.Trim(),
                    Value = kv.Value?.Trim() ?? string.Empty,
                    IncrementalOperation = AlterConfigOpType.Set
                })
                .ToList() ?? new List<ConfigEntry>();

            var resource = new ConfigResource
            {
                Type = ResourceType.Topic,
                Name = topicName
            };

            await adminClient.IncrementalAlterConfigsAsync(
                new Dictionary<ConfigResource, List<ConfigEntry>>
                {
                    [resource] = topicConfigs
                },
                new IncrementalAlterConfigsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(10)
                });

            return true;
        }

        public async Task<bool> IncreaseTopicPartitionsAsync(string bootstrapServers, string topicName, int partitionCount,
            Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();

            await adminClient.CreatePartitionsAsync(
                new[]
                {
                    new PartitionsSpecification
                    {
                        Topic = topicName,
                        IncreaseTo = partitionCount
                    }
                },
                new CreatePartitionsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(10),
                    OperationTimeout = TimeSpan.FromSeconds(10)
                });

            return true;
        }

        public async Task<bool> DeleteTopicAsync(string bootstrapServers, string topicName, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();

            await adminClient.DeleteTopicsAsync(new[] { topicName }, null);
            return true;
        }

        public async Task<List<ConsumerGroupInfo>> GetConsumerGroupsAsync(string bootstrapServers, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();

            var groups = adminClient.ListGroups(TimeSpan.FromSeconds(10))
                .Where(g => g.ProtocolType == "consumer")
                .ToList();

            if (groups.Count == 0)
            {
                return new List<ConsumerGroupInfo>();
            }

            var descriptions = await adminClient.DescribeConsumerGroupsAsync(
                groups.Select(g => g.Group),
                new DescribeConsumerGroupsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(10)
                });

            var descriptionMap = descriptions.ConsumerGroupDescriptions
                .ToDictionary(d => d.GroupId, d => d);

            var result = groups.Select(g =>
            {
                descriptionMap.TryGetValue(g.Group, out var description);
                var members = description?.Members?.Select(m => new MemberInfo
                {
                    MemberId = m.ConsumerId,
                    ClientId = m.ClientId,
                    Host = m.Host,
                    AssignedPartitions = FormatAssignedPartitions(m.Assignment?.TopicPartitions)
                }).ToList() ?? new List<MemberInfo>();

                return new ConsumerGroupInfo
                {
                    GroupId = g.Group,
                    State = description?.State.ToString() ?? g.State,
                    ProtocolType = g.ProtocolType,
                    Members = members
                };
            }).ToList();

            return result;
        }

        public async Task<List<ConsumerGroupDetail>> GetConsumerGroupDetailsAsync(string bootstrapServers, string groupId, Action<AdminClientConfig> configAction = null)
        {
            var adminConfig = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(adminConfig).Build();

            var descriptionResult = await adminClient.DescribeConsumerGroupsAsync(
                new[] { groupId },
                new DescribeConsumerGroupsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(10)
                });

            var description = descriptionResult.ConsumerGroupDescriptions.FirstOrDefault();
            if (description == null)
            {
                return new List<ConsumerGroupDetail>();
            }

            if (description.Error.Code != ErrorCode.NoError)
            {
                throw new Exception(description.Error.Reason);
            }

            var memberAssignments = description.Members
                .SelectMany(member => (member.Assignment?.TopicPartitions ?? Enumerable.Empty<TopicPartition>())
                    .Select(tp => new
                    {
                        TopicPartition = tp,
                        member.ClientId,
                        member.Host
                    }))
                .GroupBy(x => x.TopicPartition)
                .ToDictionary(g => g.Key, g => g.First());

            var topicPartitions = memberAssignments.Keys.ToList();
            if (topicPartitions.Count == 0)
            {
                var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(10));
                topicPartitions = metadata.Topics
                    .Where(t => t.Error.Code == ErrorCode.NoError && !t.Topic.StartsWith("__"))
                    .SelectMany(t => t.Partitions.Select(p => new TopicPartition(t.Topic, p.PartitionId)))
                    .ToList();
            }

            if (topicPartitions.Count == 0)
            {
                return new List<ConsumerGroupDetail>();
            }

            var offsetsResult = await adminClient.ListConsumerGroupOffsetsAsync(
                new[] { new ConsumerGroupTopicPartitions(groupId, topicPartitions) },
                new ListConsumerGroupOffsetsOptions
                {
                    RequestTimeout = TimeSpan.FromSeconds(10)
                });

            var consumerConfig = BuildConsumerConfigFromAdmin(adminConfig, $"kafka-group-detail-{Guid.NewGuid():N}", cfg =>
            {
                cfg.EnableAutoCommit = false;
                cfg.AutoOffsetReset = AutoOffsetReset.Earliest;
            });

            using var consumer = new ConsumerBuilder<Ignore, Ignore>(consumerConfig).Build();
            var details = new List<ConsumerGroupDetail>();

            foreach (var partitionOffset in offsetsResult.SelectMany(r => r.Partitions))
            {
                if (partitionOffset.Error.Code != ErrorCode.NoError || partitionOffset.Offset == Offset.Unset)
                {
                    continue;
                }

                try
                {
                    var watermarks = consumer.GetWatermarkOffsets(partitionOffset.TopicPartition);
                    memberAssignments.TryGetValue(partitionOffset.TopicPartition, out var owner);

                    details.Add(new ConsumerGroupDetail
                    {
                        GroupId = groupId,
                        Topic = partitionOffset.TopicPartition.Topic,
                        Partition = partitionOffset.TopicPartition.Partition,
                        CurrentOffset = partitionOffset.Offset.Value,
                        LogEndOffset = watermarks.High,
                        ClientId = owner?.ClientId ?? string.Empty,
                        Host = owner?.Host ?? string.Empty
                    });
                }
                catch
                {
                    // Skip partitions whose watermark cannot be read.
                }
            }

            consumer.Close();
            return details
                .OrderBy(d => d.Topic)
                .ThenBy(d => d.Partition)
                .ToList();
        }

        public async Task<bool> DeleteConsumerGroupAsync(string bootstrapServers, string groupId, Action<AdminClientConfig> configAction = null)
        {
            var config = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(config).Build();

            await adminClient.DeleteGroupsAsync(new[] { groupId }, null);
            return true;
        }

        public Task<List<MessageRecord>> BrowseMessagesAsync(string bootstrapServers, string topic,
            int? partition, long? offset, int count, string groupId = null, Action<ConsumerConfig> configAction = null)
            => ReadPageAsync(bootstrapServers, topic, partition, offset, null, count, groupId, configAction);

        public Task<List<MessageRecord>> ConsumeFromTimestampAsync(string bootstrapServers, string topic,
            DateTime timestamp, int count, string groupId = null, Action<ConsumerConfig> configAction = null)
            => ReadPageAsync(bootstrapServers, topic, null, null, timestamp, count, groupId, configAction);

        internal ConsumerConfig BuildBrowseConfig(string servers, string group, Action<ConsumerConfig> configure)
        {
            var config = BuildConsumerConfig(servers,
                string.IsNullOrWhiteSpace(group) ? $"kafka-browse-{Guid.NewGuid():N}" : group.Trim(), configure);
            // Assign explicit starts; never subscribe, consult stored group positions or commit offsets.
            config.EnableAutoCommit = false;
            config.EnableAutoOffsetStore = false;
            config.AllowAutoCreateTopics = false;
            config.AutoOffsetReset = AutoOffsetReset.Error;
            config.EnablePartitionEof = true;
            return config;
        }

        private Task<List<MessageRecord>> ReadPageAsync(string servers, string topic, int? partition, long? offset,
            DateTime? timestamp, int count, string group, Action<ConsumerConfig> configure)
        {
            if (string.IsNullOrWhiteSpace(topic) || count is < 1 or > MessageRecord.MaxPageSize || partition < 0 || offset < 0)
                throw new ArgumentException("请提供 Topic、1 至 1000 条的读取数量及非负的分区和偏移量。");
            var config = BuildBrowseConfig(servers, group, configure);
            return Task.Run(() =>
            {
                using var consumer = new ConsumerBuilder<string, string>(config).Build();
                // Reuse the exact security configuration. Cluster-wide metadata avoids
                // auto-creating a mistyped topic on a broker that allows creation.
                using var admin = new DependentAdminClientBuilder(consumer.Handle).Build();
                var metadata = admin.GetMetadata(TimeSpan.FromSeconds(10));
                var info = metadata.Topics.FirstOrDefault(t => t.Topic == topic);
                if (info == null || info.Error.IsError)
                    throw new InvalidOperationException($"Topic '{topic}' 不存在或不可访问：{info?.Error.Reason}");
                var partitions = info.Partitions.Where(p => !partition.HasValue || p.PartitionId == partition).ToList();
                if (partitions.Count == 0 || partitions.Any(p => p.Error.IsError))
                    throw new InvalidOperationException("请求的分区不存在或元数据不可用。");

                var targets = partitions.Select(p => new TopicPartition(topic, p.PartitionId)).ToList();
                var page = ReadPage(consumer, targets, offset, timestamp, count);
                consumer.Close();
                return page;
            });
        }

        internal static List<MessageRecord> ReadPage(IConsumer<string, string> consumer, List<TopicPartition> targets,
            long? offset, DateTime? timestamp, int count)
        {
            List<TopicPartitionOffset> assignments;
            if (timestamp.HasValue)
            {
                var start = new Timestamp(timestamp.Value);
                var resolved = consumer.OffsetsForTimes(
                    targets.Select(tp => new TopicPartitionTimestamp(tp, start)), TimeSpan.FromSeconds(10));
                var missing = targets.ToHashSet();
                if (resolved.Any(r => !missing.Remove(r.TopicPartition) ||
                    (r.Offset.Value < 0 && r.Offset != Offset.End)) || missing.Count != 0)
                    throw new InvalidOperationException("时间定位未返回全部分区的有效偏移量。");
                // Offset.End means that no records reach the timestamp, not "wait for the next record".
                assignments = resolved.Where(r => r.Offset != Offset.End).ToList();
            }
            else
            {
                var start = offset.HasValue ? new Offset(offset.Value) : Offset.Beginning;
                assignments = targets.Select(tp => new TopicPartitionOffset(tp, start)).ToList();
            }

            var messages = new List<MessageRecord>();
            if (assignments.Count == 0) return messages;
            consumer.Assign(assignments);
            var pending = assignments.Select(a => a.TopicPartition).ToHashSet();
            var elapsed = System.Diagnostics.Stopwatch.StartNew();
            var limit = TimeSpan.FromSeconds(15);
            while (messages.Count < count && pending.Count > 0)
            {
                var remaining = limit - elapsed.Elapsed;
                if (remaining <= TimeSpan.Zero)
                    throw new TimeoutException("读取超时，未确认全部分区的读取结果，请重试或缩小范围。");
                var result = consumer.Consume(remaining);
                if (result == null)
                    throw new TimeoutException("读取超时，无法确认是否有消息，请重试。");
                if (result.IsPartitionEOF)
                {
                    pending.Remove(result.TopicPartition);
                    continue;
                }
                // Once a partition reached EOF, don't mix later arrivals into this page.
                if (pending.Contains(result.TopicPartition))
                    messages.Add(ToMessageRecord(result));
            }
            return messages;
        }

        public async Task<bool> SendMessageAsync(string bootstrapServers, string topic, string key, string value,
            int? partition = null, Dictionary<string, string> headers = null, Action<ProducerConfig> configAction = null)
        {
            var config = BuildProducerConfig(bootstrapServers, configAction);
            using var producer = new ProducerBuilder<string, string>(config).Build();

            var msg = new Message<string, string>
            {
                Key = key,
                Value = value ?? string.Empty
            };

            if (headers != null)
            {
                msg.Headers = new Headers();
                foreach (var h in headers)
                {
                    msg.Headers.Add(h.Key, System.Text.Encoding.UTF8.GetBytes(h.Value ?? string.Empty));
                }
            }

            DeliveryResult<string, string> result;
            if (partition.HasValue)
                result = await producer.ProduceAsync(new TopicPartition(topic, new Partition(partition.Value)), msg);
            else
                result = await producer.ProduceAsync(topic, msg);

            if (result.Status == PersistenceStatus.NotPersisted)
                throw new Exception($"Message not persisted. Status: {result.Status}");

            return true;
        }

        public async Task<bool> TestConnectionAsync(string bootstrapServers, Action<AdminClientConfig> configAction = null)
        {
            try
            {
                var config = BuildAdminConfig(bootstrapServers, configAction);
                using var adminClient = new AdminClientBuilder(config).Build();
                var metadata = adminClient.GetMetadata(TimeSpan.FromSeconds(5));
                return await Task.FromResult(metadata.Brokers.Count > 0);
            }
            catch
            {
                return false;
            }
        }

        public Task<bool> ResetConsumerGroupOffsetAsync(string bootstrapServers, string groupId, string topic,
            long? offset, Action<AdminClientConfig> configAction = null)
        {
            var adminConfig = BuildAdminConfig(bootstrapServers, configAction);
            using var adminClient = new AdminClientBuilder(adminConfig).Build();

            var metadata = adminClient.GetMetadata(topic, TimeSpan.FromSeconds(10));
            var topicMeta = metadata.Topics.FirstOrDefault(t => t.Topic == topic);
            if (topicMeta == null) throw new Exception($"Topic '{topic}' not found.");

            var consumerConfig = BuildConsumerConfigFromAdmin(adminConfig, groupId, cfg =>
            {
                cfg.EnableAutoCommit = false;
                cfg.AutoOffsetReset = AutoOffsetReset.Earliest;
            });

            using var consumer = new ConsumerBuilder<Ignore, Ignore>(consumerConfig).Build();

            var topicPartitions = topicMeta.Partitions
                .Select(p => new TopicPartition(topic, p.PartitionId))
                .ToList();

            if (!offset.HasValue || offset < 0) throw new ArgumentException("请指定非负的偏移量。");
            if (topicMeta.Error.IsError || topicPartitions.Count == 0 || topicMeta.Partitions.Any(p => p.Error.IsError))
                throw new InvalidOperationException("分区元数据不完整，未提交。");
            CommitReset(consumer, topicPartitions, "specific", offset, null);
            consumer.Close();
            return Task.FromResult(true);
        }

        public Task<bool> ResetConsumerGroupOffsetsAsync(string bootstrapServers, string groupId, List<ConsumerGroupDetail> details,
            string strategy, long? offset, DateTime? timestamp, Action<AdminClientConfig> configAction = null)
        {
            if (string.IsNullOrWhiteSpace(groupId) || details == null || details.Count == 0 ||
                details.Any(d => d == null || d.GroupId != groupId || string.IsNullOrWhiteSpace(d.Topic) || d.Partition < 0))
                throw new ArgumentException("消费者组或分区列表不匹配。");
            var targets = details.Select(d => new TopicPartition(d.Topic, d.Partition)).ToList();
            if (targets.Distinct().Count() != targets.Count)
                throw new ArgumentException("重置列表中存在重复分区。");

            var adminConfig = BuildAdminConfig(bootstrapServers, configAction);
            var config = BuildConsumerConfigFromAdmin(adminConfig, groupId, cfg =>
            {
                cfg.EnableAutoCommit = false;
                cfg.EnableAutoOffsetStore = false;
                cfg.AllowAutoCreateTopics = false;
            });
            return Task.Run(() =>
            {
                using var consumer = new ConsumerBuilder<Ignore, Ignore>(config).Build();
                CommitReset(consumer, targets, strategy, offset, timestamp);
                consumer.Close();
                return true;
            });
        }

        internal static void CommitReset(IConsumer<Ignore, Ignore> consumer, List<TopicPartition> targets,
            string strategy, long? offset, DateTime? timestamp)
        {
            if (strategy == "specific" && (!offset.HasValue || offset.Value < 0))
                throw new ArgumentException("请指定非负的偏移量。");
            var resolved = new Dictionary<TopicPartition, Offset>();
            if (strategy == "timestamp")
            {
                if (!timestamp.HasValue) throw new ArgumentException("请指定时间。");
                var time = new Timestamp(timestamp.Value);
                var offsets = consumer.OffsetsForTimes(targets.Select(t => new TopicPartitionTimestamp(t, time)),
                    TimeSpan.FromSeconds(10));
                foreach (var row in offsets)
                {
                    if ((row.Offset.Value < 0 && row.Offset != Offset.End) || !resolved.TryAdd(row.TopicPartition, row.Offset))
                        throw new InvalidOperationException("时间定位返回了无效偏移量。");
                }
                if (resolved.Count != targets.Count || targets.Any(t => !resolved.ContainsKey(t)))
                    throw new InvalidOperationException("时间定位返回的分区不完整。");
            }

            // Don't start a commit until every target has a concrete, valid position.
            var positions = new List<TopicPartitionOffset>();
            foreach (var tp in targets)
            {
                var bounds = consumer.QueryWatermarkOffsets(tp, TimeSpan.FromSeconds(10));
                long position = strategy switch
                {
                    "earliest" => bounds.Low.Value,
                    "latest" => bounds.High.Value,
                    "specific" => offset.Value,
                    "timestamp" => resolved[tp] == Offset.End ? bounds.High.Value : resolved[tp].Value,
                    _ => throw new ArgumentException("不支持的重置策略。")
                };
                if (bounds.Low.Value < 0 || position < bounds.Low.Value || position > bounds.High.Value)
                    throw new InvalidOperationException($"{tp} 的目标位点超出可用范围，未提交。");
                positions.Add(new TopicPartitionOffset(tp, position));
            }
            consumer.Commit(positions);
        }

        private static MessageRecord ToMessageRecord(ConsumeResult<string, string> result)
        {
            return new MessageRecord
            {
                Topic = result.Topic,
                Partition = result.Partition,
                Offset = result.Offset.Value,
                Key = result.Message.Key,
                Value = result.Message.Value,
                Timestamp = result.Message.Timestamp.UnixTimestampMs,
                TimestampType = result.Message.Timestamp.Type.ToString(),
                HeaderEntries = result.Message.Headers?
                    .Select(h => new KeyValuePair<string, byte[]>(h.Key, h.GetValueBytes())).ToList()
                    ?? new List<KeyValuePair<string, byte[]>>()
            };
        }

        private static List<string> FormatAssignedPartitions(IEnumerable<TopicPartition> topicPartitions)
        {
            return topicPartitions?
                .Select(tp => $"{tp.Topic}[{tp.Partition}]")
                .ToList() ?? new List<string>();
        }
    }
}
