using System.Net.Http.Headers;
using System.Net.Http.Json;
using System.Text.Json;
using MessageBroker.Core;

const int TimeoutSeconds = 10;

string broker = CommandLine.Require(args, "--broker").TrimEnd('/');
string topic = CommandLine.Require(args, "--topic");
string name = CommandLine.Require(args, "--name");
string? token = CommandLine.Find(args, "--token");
if (token == null)
{
    Console.Write("Token: ");
    token = Console.ReadLine() ?? "";
}

HttpClient client = new HttpClient { Timeout = TimeSpan.FromSeconds(TimeoutSeconds) };
client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Bearer", token.Trim());
string url = $"{broker}/topics/{topic}/messages";
Console.WriteLine($"publishing to {url} as {name}; type a line and press Enter, Ctrl+D (Ctrl+Z on Windows) to quit");

string? line;
while ((line = Console.ReadLine()) != null)
{
    if (line.Length == 0)
        continue;
    try
    {
        HttpResponseMessage response = await client.PostAsJsonAsync(url, new { sender = name, body = line });
        string text = await response.Content.ReadAsStringAsync();
        if (response.IsSuccessStatusCode)
        {
            Message? message = JsonSerializer.Deserialize<Message>(text, Json.Options);
            Console.WriteLine($"-> {(int)response.StatusCode} id {message?.Id}");
        }
        else
            Console.WriteLine($"-> {(int)response.StatusCode} {response.StatusCode} {text}");
    }
    catch (TaskCanceledException)
    {
        Console.WriteLine($"-> no answer in {TimeoutSeconds} s; not sent again (POST is not idempotent)");
    }
    catch (HttpRequestException e)
    {
        Console.WriteLine($"-> {e.Message}; not sent again (POST is not idempotent)");
    }
}
