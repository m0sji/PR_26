extern alias GrpcServer;

using Grpc.Core;
using Grpc.Net.Client;
using GrpcServer::GrpcBroker;
using MessageBroker.Contract;
using Microsoft.AspNetCore.Builder;
using BrokerState = MessageBroker.Core.BrokerState;
using Rules = MessageBroker.Core.Rules;

namespace Broker.Tests;

public sealed class GrpcBrokerTests : IAsyncLifetime
{
    private readonly TestFolder _folder = new TestFolder();
    private readonly CancellationTokenSource _timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
    private BrokerState _state = null!;
    private WebApplication _app = null!;
    private GrpcChannel _channel = null!;
    private MessageBroker.Contract.Broker.BrokerClient _client = null!;

    public Task InitializeAsync()
    {
        return StartBrokerAsync();
    }

    private async Task StartBrokerAsync()
    {
        int port = TestFolder.FreePort();
        _state = _folder.NewState();
        _app = GrpcBrokerHost.Build(port, _state);
        await _app.StartAsync();
        _channel = GrpcChannel.ForAddress($"http://localhost:{port}");
        _client = new MessageBroker.Contract.Broker.BrokerClient(_channel);
    }

    private async Task StopBrokerAsync()
    {
        _channel.Dispose();
        await _app.StopAsync();
        await _app.DisposeAsync();
        _state.Dispose();
    }

    private static Metadata Auth(string token)
    {
        return new Metadata { { "authorization", "Bearer " + token } };
    }

    private Task<PublishReply> PublishAsync(string topic, string token, string body)
    {
        return _client.PublishAsync(new PublishRequest { Topic = topic, Body = body }, Auth(token)).ResponseAsync;
    }

    private async Task<GrpcSubscription> SubscribeAsync(string topic)
    {
        AsyncServerStreamingCall<Message> call = _client.Subscribe(new SubscribeRequest { Topic = topic }, cancellationToken: _timeout.Token);
        await call.ResponseHeadersAsync;
        return new GrpcSubscription(call);
    }

    private static async Task<RpcException> AssertFailsAsync(StatusCode code, Func<Task> call)
    {
        RpcException e = await Assert.ThrowsAsync<RpcException>(call);
        Assert.Equal(code, e.StatusCode);
        Assert.False(string.IsNullOrEmpty(e.Status.Detail));
        return e;
    }

    [Fact]
    public async Task PublishAnswersWithIdAndTwoSubscribersGetEveryMessageInOrder()
    {
        using GrpcSubscription first = await SubscribeAsync("grades");
        using GrpcSubscription second = await SubscribeAsync("grades");
        PublishReply reply = await PublishAsync("grades", TestFolder.TeacherToken, "Lab 3 grades are online");
        Assert.Equal(1, reply.Id);
        Assert.NotNull(reply.Time);
        for (int i = 2; i <= 5; i++)
            await PublishAsync("grades", TestFolder.TeacherToken, "message " + i);
        foreach (GrpcSubscription subscription in new[] { first, second })
        {
            List<Message> received = await subscription.ReadAsync(5, _timeout.Token);
            Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, received.Select(message => message.Id));
            Assert.Equal("grades", received[0].Topic);
            Assert.Equal("teacher", received[0].Sender);
            Assert.Equal("Lab 3 grades are online", received[0].Body);
            Assert.Equal(reply.Time, received[0].Time);
        }
    }

    [Fact]
    public async Task SubscriberGetsOnlyMessagesNewerThanItsSubscription()
    {
        await PublishAsync("grades", TestFolder.TeacherToken, "before");
        using GrpcSubscription subscription = await SubscribeAsync("grades");
        await PublishAsync("grades", TestFolder.TeacherToken, "after");
        Message received = (await subscription.ReadAsync(1, _timeout.Token)).Single();
        Assert.Equal(2, received.Id);
    }

    [Fact]
    public async Task TwoPublishersAtOnceLoseNothingAndShareNoIds()
    {
        const int PerPublisher = 200;
        using GrpcSubscription subscription = await SubscribeAsync("grades");
        List<Task<PublishReply>> publishes = new List<Task<PublishReply>>();
        for (int i = 0; i < PerPublisher; i++)
        {
            publishes.Add(PublishAsync("grades", TestFolder.TeacherToken, "teacher " + i));
            publishes.Add(PublishAsync("grades", TestFolder.AnaToken, "ana " + i));
        }
        PublishReply[] replies = await Task.WhenAll(publishes);
        Assert.Equal(Enumerable.Range(1, 2 * PerPublisher).Select(i => (long)i), replies.Select(reply => reply.Id).Order());
        List<Message> received = await subscription.ReadAsync(2 * PerPublisher, _timeout.Token);
        Assert.Equal(Enumerable.Range(1, 2 * PerPublisher).Select(i => (long)i), received.Select(message => message.Id));
        Assert.Equal(PerPublisher, received.Count(message => message.Sender == "ana"));
    }

    [Fact]
    public async Task KilledSubscriberDoesNotStopDeliveryToOthers()
    {
        GrpcSubscription killed = await SubscribeAsync("grades");
        using GrpcSubscription alive = await SubscribeAsync("grades");
        await PublishAsync("grades", TestFolder.TeacherToken, "before");
        killed.Dispose();
        await TestFolder.WaitUntilAsync(() => _state.Delivery.Count("grades") == 1);
        for (int i = 0; i < 30; i++)
            await PublishAsync("grades", TestFolder.TeacherToken, "after " + i);
        List<Message> received = await alive.ReadAsync(31, _timeout.Token);
        Assert.Equal(Enumerable.Range(1, 31).Select(i => (long)i), received.Select(message => message.Id));
    }

    [Fact]
    public async Task ListTopicsGivesEveryTopicWithItsSize()
    {
        Assert.Empty((await _client.ListTopicsAsync(new ListTopicsRequest())).Topics);
        for (int i = 0; i < 3; i++)
            await PublishAsync("grades", TestFolder.TeacherToken, "g" + i);
        for (int i = 0; i < 2; i++)
            await PublishAsync("news", TestFolder.BobToken, "n" + i);
        ListTopicsReply reply = await _client.ListTopicsAsync(new ListTopicsRequest());
        Assert.Equal(new[] { ("grades", 3L), ("news", 2L) }, reply.Topics.Select(topic => (topic.Topic, topic.Size)));
    }

    [Theory]
    [InlineData("Grades", "hello")]
    [InlineData("", "hello")]
    [InlineData("a b", "hello")]
    [InlineData("grades", "")]
    public async Task BadInputGetsInvalidArgumentAndTheBrokerStillAnswers(string topic, string body)
    {
        await AssertFailsAsync(StatusCode.InvalidArgument, () => PublishAsync(topic, TestFolder.TeacherToken, body));
        Assert.Equal(1, (await PublishAsync("grades", TestFolder.TeacherToken, "still here")).Id);
    }

    [Fact]
    public async Task TooLongBodyGetsInvalidArgument()
    {
        await AssertFailsAsync(StatusCode.InvalidArgument, () => PublishAsync("grades", TestFolder.TeacherToken, new string('x', Rules.MaxBodyLength + 1)));
    }

    [Fact]
    public async Task TooLargeRequestIsRejectedAndTheBrokerStillAnswers()
    {
        await AssertFailsAsync(StatusCode.ResourceExhausted, () => PublishAsync("grades", TestFolder.TeacherToken, new string('x', GrpcBrokerHost.MaxMessageBytes)));
        Assert.Equal(1, (await PublishAsync("grades", TestFolder.TeacherToken, "still here")).Id);
    }

    [Fact]
    public async Task SubscribeToBadTopicGetsInvalidArgument()
    {
        AsyncServerStreamingCall<Message> call = _client.Subscribe(new SubscribeRequest { Topic = "BAD!" }, cancellationToken: _timeout.Token);
        await AssertFailsAsync(StatusCode.InvalidArgument, () => call.ResponseStream.MoveNext(_timeout.Token));
    }

    [Fact]
    public async Task RestartKeepsMessagesAndIdsContinue()
    {
        for (int i = 1; i <= 3; i++)
            await PublishAsync("grades", TestFolder.TeacherToken, "m" + i);
        await StopBrokerAsync();
        await StartBrokerAsync();
        Assert.Equal(3, (await _client.ListTopicsAsync(new ListTopicsRequest())).Topics.Single().Size);
        Assert.Equal(4, (await PublishAsync("grades", TestFolder.TeacherToken, "m4")).Id);
    }

    [Fact]
    public async Task LeftoverTempFileDoesNotBreakTheLoad()
    {
        await PublishAsync("grades", TestFolder.TeacherToken, "kept");
        await StopBrokerAsync();
        string temp = Path.Combine(_folder.Data, "grades.json.tmp");
        File.WriteAllText(temp, "[{\"id\":2,\"topic\":\"gra");
        await StartBrokerAsync();
        Assert.False(File.Exists(temp));
        Assert.Equal(2, (await PublishAsync("grades", TestFolder.TeacherToken, "next")).Id);
    }

    [Fact]
    public async Task NoTokenGetsUnauthenticated()
    {
        await AssertFailsAsync(StatusCode.Unauthenticated, () => _client.PublishAsync(new PublishRequest { Topic = "grades", Body = "hello" }).ResponseAsync);
        Assert.Contains("Publish grades -> Unauthenticated no token", _folder.ReadLog());
    }

    [Fact]
    public async Task UnknownTokenGetsUnauthenticated()
    {
        await AssertFailsAsync(StatusCode.Unauthenticated, () => PublishAsync("grades", "0000000000000000", "hello"));
    }

    [Fact]
    public async Task TokenForAnotherTopicGetsPermissionDenied()
    {
        await AssertFailsAsync(StatusCode.PermissionDenied, () => PublishAsync("grades", TestFolder.BobToken, "hello"));
        Assert.Empty((await _client.ListTopicsAsync(new ListTopicsRequest())).Topics);
    }

    [Fact]
    public async Task SenderIsTheTokenName()
    {
        using GrpcSubscription subscription = await SubscribeAsync("grades");
        Metadata forged = Auth(TestFolder.AnaToken);
        forged.Add("sender", "teacher");
        await _client.PublishAsync(new PublishRequest { Topic = "grades", Body = "all students get a 10" }, forged);
        Assert.Equal("ana", (await subscription.ReadAsync(1, _timeout.Token)).Single().Sender);
    }

    public async Task DisposeAsync()
    {
        _timeout.Dispose();
        await StopBrokerAsync();
        _folder.Dispose();
    }

    private sealed class GrpcSubscription : IDisposable
    {
        private readonly AsyncServerStreamingCall<Message> _call;

        public GrpcSubscription(AsyncServerStreamingCall<Message> call)
        {
            _call = call;
        }

        public async Task<List<Message>> ReadAsync(int count, CancellationToken token)
        {
            List<Message> messages = new List<Message>();
            while (messages.Count < count)
            {
                Assert.True(await _call.ResponseStream.MoveNext(token));
                messages.Add(_call.ResponseStream.Current);
            }
            return messages;
        }

        public void Dispose()
        {
            _call.Dispose();
        }
    }
}
