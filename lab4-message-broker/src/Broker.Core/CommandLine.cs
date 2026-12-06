using System.Net.NetworkInformation;
using System.Net.Sockets;

namespace MessageBroker.Core;

public static class CommandLine
{
    public static string Get(string[] args, string name, string fallback)
    {
        return Find(args, name) ?? fallback;
    }

    public static string? Find(string[] args, string name)
    {
        int index = Array.IndexOf(args, name);
        if (index < 0 || index + 1 >= args.Length)
            return null;
        return args[index + 1];
    }

    public static string Require(string[] args, string name)
    {
        string? value = Find(args, name);
        if (value == null)
        {
            Console.Error.WriteLine($"missing {name}");
            Environment.Exit(1);
        }
        return value;
    }

    public static List<string> LocalAddresses()
    {
        List<string> addresses = new List<string>();
        foreach (NetworkInterface network in NetworkInterface.GetAllNetworkInterfaces())
        {
            if (network.OperationalStatus != OperationalStatus.Up)
                continue;
            foreach (UnicastIPAddressInformation address in network.GetIPProperties().UnicastAddresses)
            {
                if (address.Address.AddressFamily == AddressFamily.InterNetwork)
                    addresses.Add(address.Address.ToString());
            }
        }
        return addresses;
    }
}
