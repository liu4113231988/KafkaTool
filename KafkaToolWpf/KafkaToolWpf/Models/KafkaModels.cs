using System;
using System.Collections.Generic;
using System.Linq;
using System.Text;

namespace KafkaToolWpf.Models
{
    public class TopicInfo
    {
        public string TopicName { get; set; }
        public int PartitionCount { get; set; }
        public short ReplicationFactor { get; set; }
        public List<PartitionInfo> Partitions { get; set; } = new();
        public Dictionary<string, string> Configs { get; set; } = new();
        public int UnderReplicatedPartitionCount => Partitions.Count(p => p.IsUnderReplicated);
        public int OfflinePartitionCount => Partitions.Count(p => !p.HasLeader);
        public long TotalMessageCount => Partitions.Sum(p => p.MessageCount);
        public string PartitionRiskSummary => $"副本未同步 {UnderReplicatedPartitionCount} 个；无 Leader {OfflinePartitionCount} 个";
        public string HealthSummary =>
            OfflinePartitionCount > 0
                ? $"异常: {OfflinePartitionCount} 个分区无 Leader"
                : UnderReplicatedPartitionCount > 0
                    ? $"注意: {UnderReplicatedPartitionCount} 个分区副本未同步"
                    : "健康";
    }

    public class PartitionInfo
    {
        public int PartitionId { get; set; }
        public int Leader { get; set; }
        public List<int> Replicas { get; set; } = new();
        public List<int> InSyncReplicas { get; set; } = new();
        public long? EarliestOffset { get; set; }
        public long? LatestOffset { get; set; }
        public long MessageCount => (LatestOffset ?? 0) - (EarliestOffset ?? 0);
        public string ReplicasText => string.Join(", ", Replicas);
        public string InSyncReplicasText => string.Join(", ", InSyncReplicas);
        public bool HasLeader => Leader >= 0;
        public bool IsUnderReplicated => Replicas.Count != InSyncReplicas.Count;
        public string StatusText =>
            !HasLeader ? "Leader 异常" :
            IsUnderReplicated ? "副本未同步" :
            "正常";
    }

    public class BrokerInfo
    {
        public int BrokerId { get; set; }
        public string Host { get; set; }
        public int Port { get; set; }
        public string Endpoint => $"{Host}:{Port}";
    }

    public class ClusterInfo
    {
        public string ClusterId { get; set; }
        public int ControllerId { get; set; }
        public List<BrokerInfo> Brokers { get; set; } = new();
        public int TopicCount { get; set; }
        public int BrokerCount => Brokers.Count;
    }

    public class ConsumerGroupInfo
    {
        public string GroupId { get; set; }
        public string State { get; set; } // Stable, Empty, Dead, etc.
        public string ProtocolType { get; set; }
        public List<MemberInfo> Members { get; set; } = new();
        public int MemberCount => Members.Count;
    }

    public class MemberInfo
    {
        public string MemberId { get; set; }
        public string ClientId { get; set; }
        public string Host { get; set; }
        public List<string> AssignedPartitions { get; set; } = new();
        public string AssignedPartitionsText => string.Join(", ", AssignedPartitions);
    }

    public class ConsumerGroupDetail
    {
        public string GroupId { get; set; }
        public string Topic { get; set; }
        public int Partition { get; set; }
        public long CurrentOffset { get; set; }
        public long LogEndOffset { get; set; }
        public long Lag => LogEndOffset - CurrentOffset;
        public string ClientId { get; set; }
        public string Host { get; set; }
        public string TopicPartitionText => $"{Topic}[{Partition}]";
        public string OwnerText => string.IsNullOrWhiteSpace(ClientId) ? Host : $"{ClientId} @ {Host}";
    }

    public class MessageRecord
    {
        public const int MaxPageSize = 1000;
        public string Topic { get; set; }
        public int Partition { get; set; }
        public long Offset { get; set; }
        public string Key { get; set; }
        public string Value { get; set; }
        public long Timestamp { get; set; }
        public string TimestampType { get; set; }
        // Kafka headers are an ordered collection; keys may repeat and values may be null.
        // The JSON export keeps the raw bytes (base64) as well as the text preview.
        public List<KeyValuePair<string, byte[]>> HeaderEntries { get; set; } = new();
        private static readonly UTF8Encoding StrictUtf8 = new(false, true);

        // Keep the legacy JSON field only where a dictionary can faithfully represent it.
        public Dictionary<string, string> Headers
        {
            get
            {
                var values = new Dictionary<string, string>();
                foreach (var entry in HeaderEntries)
                {
                    if (entry.Value == null || values.ContainsKey(entry.Key)) return null;
                    try { values.Add(entry.Key, StrictUtf8.GetString(entry.Value)); }
                    catch (DecoderFallbackException) { return null; }
                }
                return values;
            }
        }

        public bool CanCopyToProducer => Value != null && Headers is { } values && values.All(h =>
            !string.IsNullOrWhiteSpace(h.Key) && h.Key == h.Key.Trim() && !h.Key.Contains('=') &&
            !h.Key.Contains('\r') && !h.Key.Contains('\n') && h.Value == h.Value.Trim() &&
            !h.Value.Contains('\r') && !h.Value.Contains('\n'));
        public string FormattedTimestamp => Timestamp is < 0 or > 253402300799999
            ? "—" : DateTimeOffset.FromUnixTimeMilliseconds(Timestamp).LocalDateTime.ToString("yyyy-MM-dd HH:mm:ss.fff");
        public string FormattedHeaders =>
            string.Join("; ", HeaderEntries.Select(h => $"{h.Key}={FormatHeader(h.Value)}"));

        private static string FormatHeader(byte[] bytes)
        {
            if (bytes == null) return "(null)";
            try { return StrictUtf8.GetString(bytes); }
            catch (DecoderFallbackException) { return $"base64:{Convert.ToBase64String(bytes)}"; }
        }
    }

    public class ConnectionConfig
    {
        public string Name { get; set; }
        public string BootstrapServers { get; set; }
        public bool UseSasl { get; set; }
        public string SaslMechanism { get; set; } = "PLAIN";
        public string SaslUsername { get; set; }
        public string SaslPassword { get; set; }
        public bool UseSsl { get; set; }
        public string SslCaLocation { get; set; }
        public string SslCertificateLocation { get; set; }
        public string SslKeyLocation { get; set; }
        public bool SslSkipVerify { get; set; }

        // Profiles only contain strings and value types. Never share editable objects
        // between the connection dialog, main window and persisted snapshot.
        public ConnectionConfig Copy() => (ConnectionConfig)MemberwiseClone();

        // Compare snapshots without changing identity/equality in WPF selectors.
        public bool HasSameSettings(ConnectionConfig other) =>
            other != null && Name == other.Name && BootstrapServers == other.BootstrapServers &&
            UseSasl == other.UseSasl && SaslMechanism == other.SaslMechanism &&
            SaslUsername == other.SaslUsername && SaslPassword == other.SaslPassword &&
            UseSsl == other.UseSsl && SslCaLocation == other.SslCaLocation &&
            SslCertificateLocation == other.SslCertificateLocation && SslKeyLocation == other.SslKeyLocation &&
            SslSkipVerify == other.SslSkipVerify;
    }
}
