using Confluent.Kafka;
using Confluent.Kafka.Admin;
using KafkaToolWpf.Models;
using KafkaToolWpf.Services;
using KafkaToolWpf.ViewModels;
using Prism.Commands;
using System.Reflection;

static class ClusterChecks
{
    static void Check(bool condition, string message)
    {
        if (!condition) throw new Exception(message);
    }

    public static void Run(string path)
    {
        const string server = "synthetic.invalid:9092";
        var caller = Environment.CurrentManagedThreadId;
        var created = 0;
        var disposed = 0;
        var metadata = new Metadata([new BrokerMetadata(8, "responder", 9092), new BrokerMetadata(0, "controller", 9093)],
            [new TopicMetadata("orders", [], ErrorCode.NoError), new TopicMetadata("__internal", [], ErrorCode.NoError)],
            8, "responder:9092");
        var description = Task.FromResult(new DescribeClusterResult { ClusterId = "cluster", Controller = new Node { Id = 0 } });
        Exception metadataFailure = null;
        var service = new KafkaService(config =>
        {
            Check(Environment.CurrentManagedThreadId != caller && config.BootstrapServers == server,
                "client created on dispatcher or wrong target");
            created++;
            var client = DispatchProxy.Create<IAdminClient, MetadataClient>();
            ((MetadataClient)client).OnCall = method =>
            {
                Check(Environment.CurrentManagedThreadId != caller, $"blocking Kafka call on caller: {method}");
                switch (method)
                {
                    case "GetMetadata": return metadataFailure == null ? metadata : throw metadataFailure;
                    case "ListGroups": return new List<GroupInfo>();
                    case "Dispose": disposed++; return null;
                    default: throw new Exception(method);
                }
            };
            return client;
        }, (_, options) =>
        {
            Check(options.RequestTimeout == TimeSpan.FromSeconds(10), "unbounded cluster request");
            return description;
        });

        var configured = 0;
        void Configure(AdminClientConfig config)
        {
            Check(Environment.CurrentManagedThreadId == caller, "profile read on worker");
            configured++;
        }
        ClusterInfo Read() => service.GetClusterInfoAsync(server, Configure).GetAwaiter().GetResult();
        var cluster = Read();
        Check(cluster.ClusterId == "cluster" && cluster.ControllerId == 0 && cluster.BrokerCount == 2 &&
              cluster.TopicCount == 2, "responding broker used as controller or ID 0 lost");
        foreach (var controller in new[] { null, new Node { Id = -1 } })
        {
            description = Task.FromResult(new DescribeClusterResult { Controller = controller });
            cluster = Read();
            Check(cluster.ControllerId == null && cluster.ClusterId == null, "invented cluster identity");
        }

        description = Task.FromException<DescribeClusterResult>(new KafkaException(new Error(ErrorCode.UnsupportedVersion)));
        cluster = Read();
        Check(cluster.ControllerId == null && cluster.ClusterId == null && cluster.BrokerCount == 2,
            "legacy broker lost its metadata or showed an invented ID");
        Check(service.GetTopicListAsync(server, Configure).GetAwaiter().GetResult().Single().TopicName == "orders",
            "topic list or internal topic filter changed");
        Check(service.GetConsumerGroupsAsync(server, Configure).GetAwaiter().GetResult().Count == 0, "empty group list");
        Check(service.TestConnectionAsync(server, Configure).GetAwaiter().GetResult(), "test connection");
        metadataFailure = new TimeoutException("metadata timeout");
        try
        {
            service.TestConnectionAsync(server, Configure).GetAwaiter().GetResult();
            throw new Exception("connection error suppressed");
        }
        catch (TimeoutException ex) when (ex == metadataFailure) { }
        metadataFailure = null;
        Check(created == configured && configured == 8 && disposed == created, "profile snapshot / client lifetime");

        // Keep a refresh in flight; it must not switch targets or reuse a previous controller on failure.
        var pending = new TaskCompletionSource<DescribeClusterResult>(TaskCreationOptions.RunContinuationsAsynchronously);
        description = pending.Task;
        var vm = new MainWindowViewModel(service, null, new NoLog(), path)
            { KafkaBootstrapServer = server, ClusterInfo = new ClusterInfo { ControllerId = 99 } };
        var refresh = ((AsyncDelegateCommand)vm.RefreshClusterInfoCommand).Execute();
        vm.KafkaBootstrapServer = "wrong.invalid:9092";
        Check(vm.ClusterInfo == null && !vm.CanChangeConnection && vm.KafkaBootstrapServer == server, "refresh guard");
        pending.SetException(new KafkaException(new Error(ErrorCode.ClusterAuthorizationFailed, "ACL denied")));
        refresh.WaitAsync(TimeSpan.FromSeconds(5)).GetAwaiter().GetResult();
        Check(vm.CanChangeConnection && vm.ClusterInfo == null && vm.ClusterStatus.Contains("ACL denied") &&
              created == disposed, "failed refresh hid the error, leaked the client or retained a stale ID");
        Console.WriteLine("Cluster metadata checks passed.");
    }
}

public class MetadataClient : DispatchProxy
{
    public Func<string, object> OnCall { get; set; }
    protected override object Invoke(MethodInfo method, object[] args) => OnCall(method.Name);
}
