using MessageBroker.Core;

namespace Broker.Tests;

public sealed class CoreTests : IDisposable
{
    private readonly TestFolder _folder = new TestFolder();

    [Theory]
    [InlineData("grades")]
    [InlineData("lab_4-news")]
    [InlineData("a")]
    [InlineData("abcdefghijabcdefghijabcdefghij12")]
    public void GoodTopicNames(string topic)
    {
        Assert.Null(Rules.TopicError(topic));
    }

    [Theory]
    [InlineData("")]
    [InlineData("Grades")]
    [InlineData("a b")]
    [InlineData("../etc")]
    [InlineData("abcdefghijabcdefghijabcdefghij123")]
    public void BadTopicNames(string topic)
    {
        Assert.NotNull(Rules.TopicError(topic));
    }

    [Fact]
    public void BodyRules()
    {
        Assert.Null(Rules.BodyError("hello"));
        Assert.Null(Rules.BodyError(new string('x', Rules.MaxBodyLength)));
        Assert.Equal("missing field body", Rules.BodyError(null));
        Assert.NotNull(Rules.BodyError(""));
        Assert.NotNull(Rules.BodyError(new string('x', Rules.MaxBodyLength + 1)));
    }

    [Fact]
    public void TokenChecks()
    {
        Tokens tokens = Tokens.Load(_folder.TokensFile);
        Assert.Equal(AccessResult.NoToken, tokens.Check(null, "grades").Result);
        Assert.Equal(AccessResult.NoToken, tokens.Check("Basic abc", "grades").Result);
        Assert.Equal(AccessResult.UnknownToken, tokens.Check("Bearer ffff", "grades").Result);
        Assert.Equal(AccessResult.TopicNotAllowed, tokens.Check("Bearer " + TestFolder.BobToken, "grades").Result);
        Access access = tokens.Check("Bearer " + TestFolder.AnaToken, "grades");
        Assert.Equal(AccessResult.Allowed, access.Result);
        Assert.Equal("ana", access.Name);
    }

    [Fact]
    public void MissingTokensFileAllowsNobody()
    {
        Tokens tokens = Tokens.Load(Path.Combine(_folder.Root, "none.json"));
        Assert.Empty(tokens.All);
        Assert.Equal(AccessResult.UnknownToken, tokens.Check("Bearer " + TestFolder.TeacherToken, "grades").Result);
    }

    [Fact]
    public void NewTokenIsRandomHexAndSaved()
    {
        TokenEntry first = Tokens.Add(_folder.TokensFile, "dan", new[] { "orders" });
        TokenEntry second = Tokens.Add(_folder.TokensFile, "eva", new[] { "orders" });
        Assert.Matches("^[0-9a-f]{16}$", first.Token);
        Assert.NotEqual(first.Token, second.Token);
        Tokens tokens = Tokens.Load(_folder.TokensFile);
        Assert.Equal(5, tokens.All.Count);
        Assert.Equal("dan", tokens.Check("Bearer " + first.Token, "orders").Name);
    }

    [Fact]
    public void IdsStartAtOneInEachTopicAndContinueAfterReload()
    {
        using (BrokerState state = _folder.NewState())
        {
            Assert.Equal(1, state.Store.Publish("grades", "t", "a").Id);
            Assert.Equal(2, state.Store.Publish("grades", "t", "b").Id);
            Assert.Equal(1, state.Store.Publish("news", "t", "c").Id);
        }
        using (BrokerState state = _folder.NewState())
        {
            Assert.Equal(new[] { new TopicSize("grades", 2), new TopicSize("news", 1) }, state.Store.List());
            Assert.Equal(3, state.Store.Publish("grades", "t", "d").Id);
        }
    }

    [Fact]
    public void LeftoverTempFileIsDeletedOnLoad()
    {
        using (BrokerState state = _folder.NewState())
            state.Store.Publish("grades", "t", "a");
        string temp = Path.Combine(_folder.Data, "grades.json.tmp");
        File.WriteAllText(temp, "{ half a fi");
        using (BrokerState state = _folder.NewState())
        {
            Assert.False(File.Exists(temp));
            Assert.Equal(2, state.Store.Publish("grades", "t", "b").Id);
        }
    }

    [Fact]
    public void FailedSaveIsRolledBack()
    {
        using BrokerState state = _folder.NewState();
        state.Store.Publish("grades", "t", "a");
        Directory.CreateDirectory(Path.Combine(_folder.Data, "grades.json.tmp"));
        Assert.ThrowsAny<Exception>(() => state.Store.Publish("grades", "t", "b"));
        Assert.Equal(1, state.Store.List().Single().Size);
        Directory.Delete(Path.Combine(_folder.Data, "grades.json.tmp"));
        Assert.Equal(2, state.Store.Publish("grades", "t", "c").Id);
    }

    [Fact]
    public async Task SubscriberGetsOnlyNewerMessages()
    {
        using BrokerState state = _folder.NewState();
        using CancellationTokenSource stop = new CancellationTokenSource();
        _ = state.StartDelivery(stop.Token);
        state.Store.Publish("grades", "t", "old");
        Subscriber subscriber = state.Store.Subscribe("grades", "test");
        Assert.Equal(2, subscriber.FirstId);
        state.Store.Publish("grades", "t", "new");
        Message message = await subscriber.Messages.Reader.ReadAsync(stop.Token);
        Assert.Equal("new", message.Body);
        stop.Cancel();
    }

    [Fact]
    public async Task SlowSubscriberIsDroppedAndOthersStillGetEverything()
    {
        using BrokerState state = _folder.NewState();
        using CancellationTokenSource stop = new CancellationTokenSource();
        _ = state.StartDelivery(stop.Token);
        Subscriber slow = state.Store.Subscribe("grades", "slow");
        Subscriber fast = state.Store.Subscribe("grades", "fast");
        CollectingStream collected = new CollectingStream();
        Task serving = state.Delivery.ServeAsync(fast, collected, stop.Token);
        int total = Subscriber.BufferSize + 10;
        for (int i = 0; i < total; i++)
            state.Store.Publish("grades", "t", "m" + i);
        await TestFolder.WaitUntilAsync(() => collected.Count == total);
        Assert.Equal(Enumerable.Range(1, total).Select(i => (long)i), collected.Ids());
        Assert.Equal(1, state.Delivery.Count("grades"));
        Assert.Contains($"deliver grades id={Subscriber.BufferSize + 1} -> slow too slow, dropped", _folder.ReadLog());
        Assert.Equal(Subscriber.BufferSize, slow.Messages.Reader.Count);
        stop.Cancel();
        await serving;
    }

    [Fact]
    public async Task BrokenStreamIsRemoved()
    {
        using BrokerState state = _folder.NewState();
        using CancellationTokenSource stop = new CancellationTokenSource();
        _ = state.StartDelivery(stop.Token);
        Subscriber subscriber = state.Store.Subscribe("grades", "broken");
        Task serving = state.Delivery.ServeAsync(subscriber, new BrokenStream(), stop.Token);
        state.Store.Publish("grades", "t", "a");
        await serving;
        Assert.Equal(0, state.Delivery.Count("grades"));
        Assert.Contains("deliver grades id=1 -> broken gone", _folder.ReadLog());
    }

    public void Dispose()
    {
        _folder.Dispose();
    }

    private sealed class CollectingStream : ISubscriberStream
    {
        private readonly List<Message> _messages = new List<Message>();

        public int Count
        {
            get
            {
                lock (_messages)
                    return _messages.Count;
            }
        }

        public List<long> Ids()
        {
            lock (_messages)
                return _messages.Select(message => message.Id).ToList();
        }

        public Task OpenAsync() => Task.CompletedTask;

        public Task KeepAliveAsync() => Task.CompletedTask;

        public Task WriteAsync(Message message)
        {
            lock (_messages)
                _messages.Add(message);
            return Task.CompletedTask;
        }
    }

    private sealed class BrokenStream : ISubscriberStream
    {
        public Task OpenAsync() => Task.CompletedTask;

        public Task KeepAliveAsync() => Task.CompletedTask;

        public Task WriteAsync(Message message) => throw new IOException("connection reset");
    }
}
