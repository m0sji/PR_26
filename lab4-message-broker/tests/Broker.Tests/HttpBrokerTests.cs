using System.Net;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using HttpBroker;
using MessageBroker.Core;

namespace Broker.Tests;

public sealed class HttpBrokerTests : IDisposable
{
    private readonly TestFolder _folder = new TestFolder();
    private HttpClient _client;
    private readonly CancellationTokenSource _timeout = new CancellationTokenSource(TimeSpan.FromSeconds(30));
    private BrokerState _state;
    private HttpBrokerServer _server;

    public HttpBrokerTests()
    {
        (_state, _server, _client) = StartBroker();
    }

    private (BrokerState, HttpBrokerServer, HttpClient) StartBroker()
    {
        int port = TestFolder.FreePort();
        BrokerState state = _folder.NewState();
        HttpBrokerServer server = new HttpBrokerServer(port, state);
        server.Start();
        HttpClient client = new HttpClient { BaseAddress = new Uri($"http://localhost:{port}/"), Timeout = TimeSpan.FromSeconds(10) };
        return (state, server, client);
    }

    private void StopBroker()
    {
        _client.Dispose();
        _server.Stop();
        _state.Dispose();
    }

    private Task<HttpResponseMessage> PublishAsync(string topic, string? token, string body, string sender = "someone")
    {
        string json = JsonSerializer.Serialize(new { sender, body });
        return SendAsync(HttpMethod.Post, $"topics/{topic}/messages", token, json);
    }

    private Task<HttpResponseMessage> SendAsync(HttpMethod method, string path, string? token, string? content)
    {
        HttpRequestMessage request = new HttpRequestMessage(method, path);
        if (token != null)
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", token);
        if (content != null)
            request.Content = new StringContent(content, Encoding.UTF8, "application/json");
        return _client.SendAsync(request);
    }

    private async Task<Message> PublishOkAsync(string topic, string token, string body)
    {
        HttpResponseMessage response = await PublishAsync(topic, token, body);
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        return (await ReadJsonAsync<Message>(response))!;
    }

    private static async Task<T?> ReadJsonAsync<T>(HttpResponseMessage response)
    {
        return JsonSerializer.Deserialize<T>(await response.Content.ReadAsStringAsync(), Json.Options);
    }

    private async Task<StreamSubscription> SubscribeAsync(string topic)
    {
        HttpResponseMessage response = await _client.GetAsync($"topics/{topic}/stream", HttpCompletionOption.ResponseHeadersRead, _timeout.Token);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("application/x-ndjson", response.Content.Headers.ContentType?.MediaType);
        return new StreamSubscription(response, await response.Content.ReadAsStreamAsync(_timeout.Token));
    }

    private async Task AssertErrorAsync(HttpResponseMessage response, HttpStatusCode code)
    {
        Assert.Equal(code, response.StatusCode);
        Assert.Equal("application/json", response.Content.Headers.ContentType?.MediaType);
        JsonElement body = JsonSerializer.Deserialize<JsonElement>(await response.Content.ReadAsStringAsync());
        Assert.False(string.IsNullOrEmpty(body.GetProperty("error").GetString()));
    }

    [Fact]
    public async Task PublishAnswers202AndTwoSubscribersGetEveryMessageInOrder()
    {
        using StreamSubscription first = await SubscribeAsync("grades");
        using StreamSubscription second = await SubscribeAsync("grades");
        HttpResponseMessage response = await PublishAsync("grades", TestFolder.TeacherToken, "Lab 3 grades are online");
        Assert.Equal(HttpStatusCode.Accepted, response.StatusCode);
        Assert.Equal("application/json; charset=utf-8", response.Content.Headers.ContentType?.ToString());
        Message? accepted = await ReadJsonAsync<Message>(response);
        Assert.Equal(new Message(1, "grades", "teacher", "Lab 3 grades are online", accepted!.Time), accepted);
        for (int i = 2; i <= 5; i++)
            await PublishOkAsync("grades", TestFolder.TeacherToken, "message " + i);
        foreach (StreamSubscription subscription in new[] { first, second })
        {
            List<Message> received = await subscription.ReadAsync(5, _timeout.Token);
            Assert.Equal(new long[] { 1, 2, 3, 4, 5 }, received.Select(message => message.Id));
            Assert.Equal("Lab 3 grades are online", received[0].Body);
            Assert.Equal("teacher", received[0].Sender);
        }
    }

    [Fact]
    public async Task SubscriberGetsOnlyMessagesNewerThanItsSubscription()
    {
        await PublishOkAsync("grades", TestFolder.TeacherToken, "before");
        using StreamSubscription subscription = await SubscribeAsync("grades");
        await PublishOkAsync("grades", TestFolder.TeacherToken, "after");
        Message received = (await subscription.ReadAsync(1, _timeout.Token)).Single();
        Assert.Equal(2, received.Id);
        Assert.Equal("after", received.Body);
    }

    [Fact]
    public async Task TwoPublishersAtOnceLoseNothingAndShareNoIds()
    {
        const int PerPublisher = 200;
        using StreamSubscription subscription = await SubscribeAsync("grades");
        List<Task<Message>> publishes = new List<Task<Message>>();
        for (int i = 0; i < PerPublisher; i++)
        {
            publishes.Add(PublishOkAsync("grades", TestFolder.TeacherToken, "teacher " + i));
            publishes.Add(PublishOkAsync("grades", TestFolder.AnaToken, "ana " + i));
        }
        Message[] accepted = await Task.WhenAll(publishes);
        Assert.Equal(Enumerable.Range(1, 2 * PerPublisher).Select(i => (long)i), accepted.Select(message => message.Id).Order());
        List<Message> received = await subscription.ReadAsync(2 * PerPublisher, _timeout.Token);
        Assert.Equal(Enumerable.Range(1, 2 * PerPublisher).Select(i => (long)i), received.Select(message => message.Id));
        Assert.Equal(PerPublisher, received.Count(message => message.Sender == "ana"));
        Assert.Equal(2 * PerPublisher, _state.Store.List().Single().Size);
    }

    [Fact]
    public async Task KilledSubscriberDoesNotStopDeliveryToOthers()
    {
        StreamSubscription killed = await SubscribeAsync("grades");
        using StreamSubscription alive = await SubscribeAsync("grades");
        await PublishOkAsync("grades", TestFolder.TeacherToken, "before");
        killed.Dispose();
        for (int i = 0; i < 30; i++)
            await PublishOkAsync("grades", TestFolder.TeacherToken, "after " + i);
        List<Message> received = await alive.ReadAsync(31, _timeout.Token);
        Assert.Equal(Enumerable.Range(1, 31).Select(i => (long)i), received.Select(message => message.Id));
    }

    [Fact]
    public async Task TopicsListsEveryTopicWithItsSize()
    {
        HttpResponseMessage empty = await _client.GetAsync("topics");
        Assert.Equal(HttpStatusCode.OK, empty.StatusCode);
        Assert.Equal("[]", await empty.Content.ReadAsStringAsync());
        for (int i = 0; i < 3; i++)
            await PublishOkAsync("grades", TestFolder.TeacherToken, "g" + i);
        for (int i = 0; i < 2; i++)
            await PublishOkAsync("news", TestFolder.BobToken, "n" + i);
        HttpResponseMessage response = await _client.GetAsync("topics");
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.Equal("""[{"topic":"grades","size":3},{"topic":"news","size":2}]""", await response.Content.ReadAsStringAsync());
    }

    [Theory]
    [InlineData("{not json")]
    [InlineData("\u0001\u0002garbageÿ")]
    [InlineData("")]
    [InlineData("[]")]
    [InlineData("null")]
    [InlineData("42")]
    [InlineData("""{"body":5}""")]
    [InlineData("""{"sender":"teacher"}""")]
    [InlineData("""{"sender":"teacher","body":""}""")]
    public async Task BadBodiesGet400AndTheBrokerStillAnswers(string content)
    {
        HttpResponseMessage response = await SendAsync(HttpMethod.Post, "topics/grades/messages", TestFolder.TeacherToken, content);
        await AssertErrorAsync(response, HttpStatusCode.BadRequest);
        await PublishOkAsync("grades", TestFolder.TeacherToken, "still here");
    }

    [Fact]
    public async Task TooLongBodyGets400()
    {
        HttpResponseMessage response = await PublishAsync("grades", TestFolder.TeacherToken, new string('x', Rules.MaxBodyLength + 1));
        await AssertErrorAsync(response, HttpStatusCode.BadRequest);
    }

    [Theory]
    [InlineData("topics/Grades/messages")]
    [InlineData("topics/a%20b/messages")]
    [InlineData("topics/abcdefghijabcdefghijabcdefghij123/messages")]
    public async Task BadTopicGets400(string path)
    {
        HttpResponseMessage response = await SendAsync(HttpMethod.Post, path, TestFolder.TeacherToken, """{"sender":"x","body":"y"}""");
        await AssertErrorAsync(response, HttpStatusCode.BadRequest);
        HttpResponseMessage stream = await _client.GetAsync(path.Replace("messages", "stream"));
        await AssertErrorAsync(stream, HttpStatusCode.BadRequest);
    }

    [Theory]
    [InlineData("")]
    [InlineData("nothing")]
    [InlineData("topics/grades")]
    [InlineData("topics/grades/other")]
    [InlineData("topics/grades/messages/1")]
    public async Task UnknownPathGets404(string path)
    {
        await AssertErrorAsync(await _client.GetAsync(path), HttpStatusCode.NotFound);
    }

    [Theory]
    [InlineData("GET", "topics/grades/messages", "POST")]
    [InlineData("PUT", "topics/grades/messages", "POST")]
    [InlineData("POST", "topics/grades/stream", "GET")]
    [InlineData("DELETE", "topics", "GET")]
    public async Task WrongMethodGets405WithAllow(string method, string path, string allowed)
    {
        HttpResponseMessage response = await SendAsync(new HttpMethod(method), path, TestFolder.TeacherToken, method == "GET" || method == "DELETE" ? null : "{}");
        await AssertErrorAsync(response, HttpStatusCode.MethodNotAllowed);
        Assert.Equal(new[] { allowed }, response.Content.Headers.Allow);
    }

    [Fact]
    public async Task TooLargeRequestGets413AndTheBrokerStillAnswers()
    {
        string content = JsonSerializer.Serialize(new { sender = "x", body = new string('x', HttpBrokerServer.MaxRequestBytes) });
        HttpResponseMessage response = await SendAsync(HttpMethod.Post, "topics/grades/messages", TestFolder.TeacherToken, content);
        await AssertErrorAsync(response, HttpStatusCode.RequestEntityTooLarge);
        await PublishOkAsync("grades", TestFolder.TeacherToken, "still here");
    }

    [Fact]
    public async Task ExceptionGets500AndTheBrokerStillAnswers()
    {
        await PublishOkAsync("grades", TestFolder.TeacherToken, "first");
        string blocker = Path.Combine(_folder.Data, "grades.json.tmp");
        Directory.CreateDirectory(blocker);
        HttpResponseMessage response = await PublishAsync("grades", TestFolder.TeacherToken, "fails");
        await AssertErrorAsync(response, HttpStatusCode.InternalServerError);
        Directory.Delete(blocker);
        Message next = await PublishOkAsync("grades", TestFolder.TeacherToken, "works again");
        Assert.Equal(2, next.Id);
        Assert.Contains("POST /topics/grades/messages -> 500", _folder.ReadLog());
    }

    [Fact]
    public async Task RestartKeepsMessagesAndIdsContinue()
    {
        for (int i = 1; i <= 3; i++)
            await PublishOkAsync("grades", TestFolder.TeacherToken, "m" + i);
        StopBroker();
        (_state, _server, _client) = StartBroker();
        Assert.Equal("""[{"topic":"grades","size":3}]""", await _client.GetStringAsync("topics"));
        Assert.Equal(4, (await PublishOkAsync("grades", TestFolder.TeacherToken, "m4")).Id);
        List<Message> stored = JsonSerializer.Deserialize<List<Message>>(File.ReadAllText(Path.Combine(_folder.Data, "grades.json")), Json.Options)!;
        Assert.Equal(new[] { "m1", "m2", "m3", "m4" }, stored.Select(message => message.Body));
    }

    [Fact]
    public async Task LeftoverTempFileDoesNotBreakTheLoad()
    {
        await PublishOkAsync("grades", TestFolder.TeacherToken, "kept");
        StopBroker();
        string temp = Path.Combine(_folder.Data, "grades.json.tmp");
        File.WriteAllText(temp, "[{\"id\":2,\"topic\":\"gra");
        (_state, _server, _client) = StartBroker();
        Assert.False(File.Exists(temp));
        Assert.Equal("""[{"topic":"grades","size":1}]""", await _client.GetStringAsync("topics"));
        Assert.Equal(2, (await PublishOkAsync("grades", TestFolder.TeacherToken, "next")).Id);
    }

    [Fact]
    public async Task NoTokenGets401WithWwwAuthenticate()
    {
        HttpResponseMessage response = await PublishAsync("grades", null, "hello");
        await AssertErrorAsync(response, HttpStatusCode.Unauthorized);
        Assert.Equal("Bearer", response.Headers.WwwAuthenticate.Single().Scheme);
        Assert.Contains("POST grades -> 401 no token", _folder.ReadLog());
    }

    [Fact]
    public async Task UnknownTokenGets401WithWwwAuthenticate()
    {
        HttpResponseMessage response = await PublishAsync("grades", "0000000000000000", "hello");
        await AssertErrorAsync(response, HttpStatusCode.Unauthorized);
        Assert.Equal("Bearer", response.Headers.WwwAuthenticate.Single().Scheme);
    }

    [Fact]
    public async Task TokenForAnotherTopicGets403()
    {
        HttpResponseMessage response = await PublishAsync("grades", TestFolder.BobToken, "hello");
        await AssertErrorAsync(response, HttpStatusCode.Forbidden);
        Assert.Equal("[]", await _client.GetStringAsync("topics"));
    }

    [Fact]
    public async Task ForgedSenderIsReplacedByTheTokenName()
    {
        using StreamSubscription subscription = await SubscribeAsync("grades");
        HttpResponseMessage response = await PublishAsync("grades", TestFolder.AnaToken, "all students get a 10", sender: "teacher");
        Assert.Equal("ana", (await ReadJsonAsync<Message>(response))!.Sender);
        Assert.Equal("ana", (await subscription.ReadAsync(1, _timeout.Token)).Single().Sender);
    }

    [Fact]
    public async Task SubscribingNeedsNoToken()
    {
        using StreamSubscription subscription = await SubscribeAsync("news");
        HttpResponseMessage topics = await _client.GetAsync("topics");
        Assert.Equal(HttpStatusCode.OK, topics.StatusCode);
    }

    public void Dispose()
    {
        _timeout.Dispose();
        StopBroker();
        _folder.Dispose();
    }

    private sealed class StreamSubscription : IDisposable
    {
        private readonly HttpResponseMessage _response;
        private readonly StreamReader _reader;

        public StreamSubscription(HttpResponseMessage response, Stream stream)
        {
            _response = response;
            _reader = new StreamReader(stream);
        }

        public async Task<List<Message>> ReadAsync(int count, CancellationToken token)
        {
            List<Message> messages = new List<Message>();
            while (messages.Count < count)
            {
                string? line = await _reader.ReadLineAsync(token);
                Assert.NotNull(line);
                if (line.Length > 0)
                    messages.Add(JsonSerializer.Deserialize<Message>(line, Json.Options)!);
            }
            return messages;
        }

        public void Dispose()
        {
            _reader.Dispose();
            _response.Dispose();
        }
    }
}
