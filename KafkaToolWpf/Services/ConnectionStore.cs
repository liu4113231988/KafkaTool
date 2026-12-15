using KafkaToolWpf.Models;
using System;
using System.Collections.Generic;
using System.IO;
using System.Linq;
using System.Text.Json;

namespace KafkaToolWpf.Services
{
    internal static class ConnectionStore
    {
        public static readonly string LocalPath = Path.Combine(
            Environment.GetFolderPath(Environment.SpecialFolder.LocalApplicationData),
            "KafkaTool", "connections.json");

        public static IReadOnlyList<string> Mechanisms { get; } =
            new[] { "PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "GSSAPI" };

        private static List<ConnectionConfig> Parse(string path) =>
            JsonSerializer.Deserialize<List<ConnectionConfig>>(File.ReadAllText(path),
                new JsonSerializerOptions { PropertyNameCaseInsensitive = true });

        public static List<ConnectionConfig> Read(string path)
        {
            var profiles = Parse(path);
            Validate(profiles);
            return profiles;
        }

        public static List<ConnectionConfig> ReadLocal(string path, out bool repairedNames)
        {
            var profiles = Parse(path);
            repairedNames = false;

            // Older versions allowed ambiguous renames. Preserve every row and
            // reserve existing suffixes before disambiguating only later duplicates.
            if (profiles != null)
            {
                var reserved = new HashSet<string>(profiles.Select(p => p?.Name?.Trim()), StringComparer.OrdinalIgnoreCase);
                var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
                foreach (var profile in profiles)
                {
                    if (string.IsNullOrWhiteSpace(profile?.Name)) continue;
                    var name = profile.Name.Trim();
                    if (seen.Add(name)) continue;
                    var suffix = 2;
                    while (!reserved.Add($"{name} ({suffix})")) suffix++;
                    profile.Name = $"{name} ({suffix})";
                    repairedNames = true;
                }
            }
            Validate(profiles);
            return profiles;
        }

        public static void Validate(IReadOnlyList<ConnectionConfig> profiles)
        {
            if (profiles == null)
                throw new InvalidDataException("配置必须是连接列表。");

            var names = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var profile in profiles)
            {
                if (profile == null || string.IsNullOrWhiteSpace(profile.Name) ||
                    string.IsNullOrWhiteSpace(profile.BootstrapServers))
                    throw new InvalidDataException("连接名称和 Broker 地址不能为空。");
                if (!names.Add(profile.Name.Trim()))
                    throw new InvalidDataException("连接名称重复，请使用不同的名称。");
                if (profile.UseSasl && !Mechanisms.Contains(profile.SaslMechanism))
                    throw new InvalidDataException("请选择支持的 SASL 机制。");
            }
        }

        // The existing JSON format is a bare array. Keep the active profile first on
        // disk so a restart restores it, without reordering the editor during a save.
        public static void Write(string path, IReadOnlyList<ConnectionConfig> profiles, int activeIndex = -1)
        {
            Validate(profiles);
            if (activeIndex < -1 || activeIndex >= profiles.Count)
                throw new InvalidDataException("当前连接不在保存列表中。");

            var ordered = profiles.OrderByDescending(p => activeIndex >= 0 && ReferenceEquals(p, profiles[activeIndex]));
            var bytes = JsonSerializer.SerializeToUtf8Bytes(ordered, new JsonSerializerOptions { WriteIndented = true });
            var directory = Path.GetDirectoryName(Path.GetFullPath(path));
            Directory.CreateDirectory(directory);
            var temp = Path.Combine(directory, $".connections-{Guid.NewGuid():N}.tmp");
            try
            {
                using (var stream = new FileStream(temp, FileMode.CreateNew, FileAccess.Write, FileShare.None))
                {
                    stream.Write(bytes);
                    stream.Flush(flushToDisk: true);
                }

                if (File.Exists(path))
                    File.Replace(temp, path, null);
                else
                    File.Move(temp, path);
            }
            finally
            {
                if (File.Exists(temp)) File.Delete(temp);
            }
        }
    }
}
