import java.io.BufferedReader;
import java.io.BufferedWriter;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.nio.charset.StandardCharsets;

public class CoffeeClient {
    private static final int CONNECT_TIMEOUT_MS = 5000;

    private final Socket socket;
    private final Writer out;
    private volatile boolean quitting = false;

    private CoffeeClient(Socket socket) throws IOException {
        this.socket = socket;
        this.out = new BufferedWriter(new OutputStreamWriter(socket.getOutputStream(), StandardCharsets.UTF_8));
    }

    public static void main(String[] args) {
        String role = "client";
        String host = "127.0.0.1";
        int port = 5000;

        for (int i = 0; i < args.length; i++) {
            String a = args[i];
            if (i + 1 >= args.length) {
                usage("missing value for " + a);
            }
            String v = args[++i];
            switch (a) {
                case "--role" -> role = v.toLowerCase();
                case "--host" -> host = v;
                case "--port" -> {
                    try {
                        port = Integer.parseInt(v);
                    } catch (NumberFormatException e) {
                        usage("port must be a number");
                    }
                }
                default -> usage("unknown option " + a);
            }
        }
        if (!role.equals("client") && !role.equals("provider")) {
            usage("role must be client or provider");
        }
        if (port < 1 || port > 65535) {
            usage("port must be 1..65535");
        }

        Socket socket = new Socket();
        try {
            socket.connect(new InetSocketAddress(host, port), CONNECT_TIMEOUT_MS);
            socket.setKeepAlive(true);
        } catch (IOException e) {
            System.out.println("Cannot connect to " + host + ":" + port + ": " + e.getMessage());
            System.exit(1);
        }
        System.out.println("Connected to " + host + ":" + port + " as " + role);

        try {
            new CoffeeClient(socket).run(role);
        } catch (IOException e) {
            System.out.println("Error: " + e.getMessage());
            System.exit(1);
        }
    }

    private void run(String role) throws IOException {
        // The receiver prints server messages as soon as they arrive, even while the user is typing.
        Thread receiver = new Thread(this::receiveLoop, "receiver");
        receiver.setDaemon(true);
        receiver.start();

        send("ROLE " + role.toUpperCase());
        printHelp(role);

        BufferedReader stdin = new BufferedReader(new InputStreamReader(System.in));
        String line;
        while ((line = stdin.readLine()) != null) {
            line = line.trim();
            if (line.isEmpty()) {
                continue;
            }
            if (line.equalsIgnoreCase("help")) {
                printHelp(role);
                continue;
            }
            if (line.equalsIgnoreCase("quit")) {
                break;
            }
            send(line);
        }

        quitting = true;
        send("QUIT");
        try {
            receiver.join(3000);
        } catch (InterruptedException ignored) {
            Thread.currentThread().interrupt();
        }
        System.out.println("Bye.");
        System.exit(0);
    }

    private void receiveLoop() {
        try {
            BufferedReader in = new BufferedReader(new InputStreamReader(socket.getInputStream(), StandardCharsets.UTF_8));
            String line;
            while ((line = in.readLine()) != null) {
                System.out.println("<< " + line);
            }
            if (!quitting) {
                System.out.println("Server closed the connection.");
            }
        } catch (IOException e) {
            if (!quitting) {
                System.out.println("Connection lost: " + e.getMessage());
            }
        }
        closeQuietly();
        System.exit(0);
    }

    private synchronized void send(String line) {
        try {
            out.write(line + "\n");
            out.flush();
        } catch (IOException e) {
            if (!quitting) {
                System.out.println("Cannot send, connection lost: " + e.getMessage());
            }
            closeQuietly();
            System.exit(0);
        }
    }

    private void closeQuietly() {
        try {
            socket.close();
        } catch (IOException ignored) {
        }
    }

    private static void printHelp(String role) {
        System.out.println("Commands:");
        System.out.println("  MENU                                show the stock");
        System.out.println("  ORDER <product> <qty> [...]         e.g. ORDER coffee 2 croissant 1");
        if (role.equals("provider")) {
            System.out.println("  DELIVER <product> <qty> [...]       e.g. DELIVER tea 20");
        }
        System.out.println("  HELP                                show this help");
        System.out.println("  QUIT                                disconnect");
        System.out.println("Products: coffee (4 s), tea (3 s), croissant (2 s)");
    }

    private static void usage(String error) {
        System.out.println("Error: " + error);
        System.out.println("Usage: java CoffeeClient --role client|provider --host H --port P");
        System.exit(2);
    }
}
