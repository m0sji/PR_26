using System.Text.Json;

namespace MessageBroker.Core;

public static class Json
{
    public static readonly JsonSerializerOptions Options = new JsonSerializerOptions(JsonSerializerDefaults.Web);
}
