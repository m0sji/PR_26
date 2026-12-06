using System.Text.Json;
using MessageBroker.Core;

const int RetrySeconds = 2;

string broker = CommandLine.Require(args, "--broker").TrimEnd('/');
string topic = CommandLine.Require(args, "--topic");

HttpClient client = new HttpClient { Timeout = Timeout.InfiniteTimeSpan };
string url = $"{broker}/topics/{topic}/stream";

CancellationTokenSource stop = new CancellationTokenSource();
Console.CancelKeyPress += (sender, e) =>
{
    e.Cancel = true;
    stop.Cancel();
};

while (!stop.IsCancellationRequested)
{
    try
    {
        using HttpResponseMessage response = await client.GetAsync(url, HttpCompletionOption.ResponseHeadersRead, stop.Token);
        if (!response.IsSuccessStatusCode)
        {
            Console.WriteLine($"GET {url} -> {(int)response.StatusCode} {response.StatusCode} {await response.Content.ReadAsStringAsync(stop.Token)}");
            if ((int)response.StatusCode < 500)
                return;
        }
        else
        {
            Console.WriteLine($"subscribed to {topic} at {broker}");
            using StreamReader reader = new StreamReader(await response.Content.ReadAsStreamAsync(stop.Token));
            string? line;
            while ((line = await reader.ReadLineAsync(stop.Token)) != null)
            {
                if (line.Length == 0)
                    continue;
                Message? message = JsonSerializer.Deserialize<Message>(line, Json.Options);
                if (message != null)
                    Console.WriteLine($"[{message.Topic}] {message.Sender}: {message.Body}");
            }
            Console.WriteLine("the broker closed the stream");
        }
    }
    catch (OperationCanceledException) when (stop.IsCancellationRequested)
    {
        break;
    }
    catch (HttpRequestException e)
    {
        Console.WriteLine($"{e.Message}");
    }
    catch (IOException e)
    {
        Console.WriteLine($"connection lost: {e.Message}");
    }
    try
    {
        Console.WriteLine($"again in {RetrySeconds} s");
        await Task.Delay(TimeSpan.FromSeconds(RetrySeconds), stop.Token);
    }
    catch (OperationCanceledException)
    {
        break;
    }
}
Console.WriteLine("unsubscribed");
