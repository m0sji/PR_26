using System.Text.Encodings.Web;
using System.Text.Json;

namespace MessageBroker.Core;

public static class Json
{
    public static readonly JsonSerializerOptions Options = new JsonSerializerOptions(JsonSerializerDefaults.Web)
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
    };

    public static readonly JsonSerializerOptions Indented = new JsonSerializerOptions(Options) { WriteIndented = true };
}
