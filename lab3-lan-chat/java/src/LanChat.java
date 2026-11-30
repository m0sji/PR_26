import java.io.BufferedReader;
import java.io.FileOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.io.OutputStreamWriter;
import java.io.PrintWriter;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.InetSocketAddress;
import java.net.MulticastSocket;
import java.net.NetworkInterface;
import java.net.StandardSocketOptions;
import java.nio.ByteBuffer;
import java.nio.charset.CharacterCodingException;
import java.nio.charset.Charset;
import java.nio.charset.CodingErrorAction;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.security.GeneralSecurityException;
import java.security.SecureRandom;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Base64;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.regex.Matcher;
import java.util.regex.Pattern;
import javax.crypto.AEADBadTagException;
import javax.crypto.Cipher;
import javax.crypto.SecretKeyFactory;
import javax.crypto.spec.GCMParameterSpec;
import javax.crypto.spec.PBEKeySpec;
import javax.crypto.spec.SecretKeySpec;

public class LanChat {
    static final int DEFAULT_PORT = 42424;
    static final String DEFAULT_GROUP = "239.255.42.99";
    static final int PROTOCOL_VERSION = 1;
    static final long JOIN_WAIT_MS = 1000;
    static final long HEARTBEAT_INTERVAL_MS = 5000;
    static final long PEER_TIMEOUT_MS = 15000;
    static final long TIMER_TICK_MS = 500;
    static final int MAX_TEXT_CHARS = 500;
    static final int MAX_DATAGRAM_BYTES = 1400;
    static final int RECV_BUFFER = 65535;
    static final int MULTICAST_TTL = 1;
    static final Pattern NAME_PATTERN = Pattern.compile("[A-Za-z0-9_-]{1,20}");
    static final Pattern ID_PATTERN = Pattern.compile("[0-9a-f]{32}");
    static final int MAX_REASON_CHARS = 100;
    static final int KDF_ITERATIONS = 200_000;
    static final String KDF_SALT_PREFIX = "lan-chat-v1|";
    static final int KEY_BITS = 256;
    static final int NONCE_BYTES = 12;
    static final int TAG_BITS = 128;
    static final int TAG_BYTES = 16;
    static final String LOG_DIR = "logs";
    static final String PROMPT = "> ";

    static final Map<String, String[]> TYPE_FIELDS = Map.of(
            "hello", new String[] {},
            "here", new String[] {},
            "taken", new String[] {},
            "heartbeat", new String[] {},
            "bye", new String[] {},
            "msg", new String[] {"text"},
            "pm", new String[] {"to", "nonce", "ct"},
            "pm_err", new String[] {"to", "reason"});

    record Peer(String id, InetAddress ip, int port, long lastSeen) {}

    static class DecryptException extends Exception {
        private static final long serialVersionUID = 1L;

        DecryptException(String reason) {
            super(reason);
        }
    }

    final String name;
    final int port;
    final InetAddress group;
    final String id = UUID.randomUUID().toString().replace("-", "");
    final SecretKeySpec key;
    final SecureRandom random = new SecureRandom();
    final Map<String, Peer> peers = new HashMap<>();
    final Object printLock = new Object();
    final Object stateLock = new Object();
    final CountDownLatch refused = new CountDownLatch(1);
    final Map<String, BiFunction<Map<String, Object>, InetAddress, String>> handlers = new HashMap<>();
    final Map<String, BiFunction<LanChat, String, Boolean>> commands = new LinkedHashMap<>();
    volatile boolean joined;
    volatile boolean stopping;
    String refuseReason = "";
    final DatagramLog log;
    final MulticastSocket groupSocket;
    final DatagramSocket directSocket;
    final int directPort;

    LanChat(String name, int port, String passphrase, InetAddress group, NetworkInterface iface)
            throws IOException, GeneralSecurityException {
        this.name = name;
        this.port = port;
        this.group = group;
        this.key = deriveKey(passphrase, port);
        this.log = new DatagramLog(Path.of(LOG_DIR, name + ".log"));
        this.groupSocket = openGroupSocket(group, port, iface);
        this.directSocket = new DatagramSocket(0);
        this.directPort = directSocket.getLocalPort();
        handlers.put("hello", this::onHello);
        handlers.put("here", this::onHere);
        handlers.put("taken", this::onTaken);
        handlers.put("heartbeat", this::onHeartbeat);
        handlers.put("bye", this::onBye);
        handlers.put("msg", this::onMsg);
        handlers.put("pm", this::onPm);
        handlers.put("pm_err", this::onPmErr);
        commands.put("/help", LanChat::cmdHelp);
        commands.put("/users", LanChat::cmdUsers);
        commands.put("/msg", LanChat::cmdMsg);
        commands.put("/quit", LanChat::cmdQuit);
    }

    static boolean isValidName(Object value) {
        return value instanceof String s && NAME_PATTERN.matcher(s).matches();
    }

    static boolean isInt(Object value) {
        return value instanceof Long;
    }

    static int textLength(String text) {
        return text.codePointCount(0, text.length());
    }

    static String decodeUtf8(byte[] data) throws CharacterCodingException {
        return StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(data))
                .toString();
    }

    static String findProblem(Map<String, Object> msg) {
        Object version = msg.get("v");
        if (!isInt(version) || (Long) version != PROTOCOL_VERSION) {
            return "bad version";
        }
        Object kind = msg.get("type");
        if (!(kind instanceof String) || !TYPE_FIELDS.containsKey(kind)) {
            return "unknown type";
        }
        if (!(msg.get("id") instanceof String id) || !ID_PATTERN.matcher(id).matches()) {
            return "bad id";
        }
        if (!isValidName(msg.get("name"))) {
            return "bad name";
        }
        Object port = msg.get("port");
        if (!isInt(port) || (Long) port < 1 || (Long) port > 65535) {
            return "bad port";
        }
        for (String field : TYPE_FIELDS.get(kind)) {
            if (!(msg.get(field) instanceof String)) {
                return "missing or bad " + field;
            }
        }
        if (kind.equals("msg")) {
            int length = textLength((String) msg.get("text"));
            if (length < 1 || length > MAX_TEXT_CHARS) {
                return "bad text length";
            }
        }
        if ((kind.equals("pm") || kind.equals("pm_err")) && !isValidName(msg.get("to"))) {
            return "bad to";
        }
        if (kind.equals("pm_err") && textLength((String) msg.get("reason")) > MAX_REASON_CHARS) {
            return "reason too long";
        }
        return null;
    }

    static SecretKeySpec deriveKey(String passphrase, int port) throws GeneralSecurityException {
        byte[] salt = (KDF_SALT_PREFIX + port).getBytes(StandardCharsets.US_ASCII);
        PBEKeySpec spec = new PBEKeySpec(passphrase.toCharArray(), salt, KDF_ITERATIONS, KEY_BITS);
        byte[] raw = SecretKeyFactory.getInstance("PBKDF2WithHmacSHA256").generateSecret(spec).getEncoded();
        return new SecretKeySpec(raw, "AES");
    }

    static byte[] privateAad(String sender, String receiver) {
        return (sender + "|" + receiver).getBytes(StandardCharsets.UTF_8);
    }

    String[] encryptPrivate(String receiver, String text) throws GeneralSecurityException {
        byte[] nonce = new byte[NONCE_BYTES];
        random.nextBytes(nonce);
        Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
        cipher.init(Cipher.ENCRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, nonce));
        cipher.updateAAD(privateAad(name, receiver));
        byte[] ct = cipher.doFinal(text.getBytes(StandardCharsets.UTF_8));
        Base64.Encoder encoder = Base64.getEncoder();
        return new String[] {encoder.encodeToString(nonce), encoder.encodeToString(ct)};
    }

    static String decryptPrivate(SecretKeySpec key, String sender, String receiver, String nonceB64, String ctB64)
            throws DecryptException {
        byte[] nonce;
        byte[] ct;
        try {
            nonce = Base64.getDecoder().decode(nonceB64);
            ct = Base64.getDecoder().decode(ctB64);
        } catch (IllegalArgumentException e) {
            throw new DecryptException("bad base64");
        }
        if (nonce.length != NONCE_BYTES) {
            throw new DecryptException("bad nonce");
        }
        if (ct.length < TAG_BYTES) {
            throw new DecryptException("bad ciphertext");
        }
        byte[] plain;
        try {
            Cipher cipher = Cipher.getInstance("AES/GCM/NoPadding");
            cipher.init(Cipher.DECRYPT_MODE, key, new GCMParameterSpec(TAG_BITS, nonce));
            cipher.updateAAD(privateAad(sender, receiver));
            plain = cipher.doFinal(ct);
        } catch (AEADBadTagException e) {
            throw new DecryptException("bad tag");
        } catch (GeneralSecurityException e) {
            throw new DecryptException("decrypt error");
        }
        String text;
        try {
            text = decodeUtf8(plain);
        } catch (CharacterCodingException e) {
            throw new DecryptException("not utf-8");
        }
        int length = textLength(text);
        if (length < 1 || length > MAX_TEXT_CHARS) {
            throw new DecryptException("bad text length");
        }
        return text;
    }

    static MulticastSocket openGroupSocket(InetAddress group, int port, NetworkInterface iface) throws IOException {
        MulticastSocket sock = new MulticastSocket(null);
        sock.setReuseAddress(true);
        if (sock.supportedOptions().contains(StandardSocketOptions.SO_REUSEPORT)) {
            sock.setOption(StandardSocketOptions.SO_REUSEPORT, true);
        }
        sock.bind(new InetSocketAddress(port));
        sock.setOption(StandardSocketOptions.IP_MULTICAST_LOOP, true);
        sock.setTimeToLive(MULTICAST_TTL);
        if (iface != null) {
            sock.setNetworkInterface(iface);
        }
        sock.joinGroup(new InetSocketAddress(group, 0), iface);
        return sock;
    }

    void say(String line) {
        synchronized (printLock) {
            System.out.print("\r" + line + "\n" + PROMPT);
            System.out.flush();
        }
    }

    byte[] build(String kind, String... fields) {
        Map<String, Object> msg = new LinkedHashMap<>();
        msg.put("v", PROTOCOL_VERSION);
        msg.put("type", kind);
        msg.put("id", id);
        msg.put("name", name);
        msg.put("port", directPort);
        for (int i = 0; i + 1 < fields.length; i += 2) {
            msg.put(fields[i], fields[i + 1]);
        }
        return Json.write(msg).getBytes(StandardCharsets.UTF_8);
    }

    void send(DatagramSocket sock, byte[] data, InetAddress ip, int toPort, String kind) {
        try {
            sock.send(new DatagramPacket(data, data.length, ip, toPort));
            log.write("SEND", ip, toPort, kind, data.length, "");
        } catch (IOException e) {
            log.write("SEND", ip, toPort, kind, data.length, "error: " + e.getMessage());
        }
    }

    void sendGroup(String kind, String... fields) {
        send(groupSocket, build(kind, fields), group, port, kind);
    }

    void sendDirect(String kind, InetAddress ip, int toPort, String... fields) {
        send(directSocket, build(kind, fields), ip, toPort, kind);
    }

    void startReceivers() {
        for (DatagramSocket sock : List.of(groupSocket, directSocket)) {
            Thread thread = new Thread(() -> receiveLoop(sock));
            thread.setDaemon(true);
            thread.start();
        }
    }

    void receiveLoop(DatagramSocket sock) {
        byte[] buffer = new byte[RECV_BUFFER];
        while (!stopping) {
            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
            try {
                sock.receive(packet);
            } catch (IOException e) {
                if (sock.isClosed()) {
                    return;
                }
                continue;
            }
            byte[] data = Arrays.copyOf(buffer, packet.getLength());
            try {
                handleDatagram(data, packet.getAddress(), packet.getPort());
            } catch (Throwable t) {
                log.write("DROP", packet.getAddress(), packet.getPort(), "?", data.length, "drop: internal error " + t);
            }
        }
    }

    void handleDatagram(byte[] data, InetAddress ip, int fromPort) {
        Map<String, Object> msg = null;
        String problem;
        if (data.length > MAX_DATAGRAM_BYTES) {
            problem = "too big";
        } else {
            problem = null;
            String text = null;
            try {
                text = decodeUtf8(data);
            } catch (CharacterCodingException e) {
                problem = "not utf-8";
            }
            if (problem == null) {
                try {
                    Object value = Json.parse(text);
                    if (value instanceof Map<?, ?> map) {
                        @SuppressWarnings("unchecked")
                        Map<String, Object> object = (Map<String, Object>) map;
                        msg = object;
                        problem = findProblem(msg);
                    } else {
                        problem = "not an object";
                    }
                } catch (IllegalArgumentException e) {
                    problem = "bad json";
                }
            }
        }
        if (problem != null) {
            String kind = msg != null && msg.get("type") instanceof String s ? s : "?";
            log.write("DROP", ip, fromPort, kind.length() > 20 ? kind.substring(0, 20) : kind, data.length,
                    "drop: " + problem);
            return;
        }
        String kind = (String) msg.get("type");
        if (msg.get("id").equals(id)) {
            log.write("RECV", ip, fromPort, kind, data.length, "own");
            if (kind.equals("msg")) {
                showGeneral(msg);
            }
            return;
        }
        problem = handlers.get(kind).apply(msg, ip);
        if (problem != null) {
            log.write("DROP", ip, fromPort, kind, data.length, "drop: " + problem);
        } else {
            log.write("RECV", ip, fromPort, kind, data.length, "");
        }
    }

    static String str(Map<String, Object> msg, String field) {
        return (String) msg.get(field);
    }

    static int peerPort(Map<String, Object> msg) {
        return ((Long) msg.get("port")).intValue();
    }

    String onHello(Map<String, Object> msg, InetAddress ip) {
        if (str(msg, "name").equals(name)) {
            return onNameClash(msg, ip);
        }
        touchPeer(msg, ip);
        if (joined) {
            sendDirect("here", ip, peerPort(msg));
        }
        return null;
    }

    String onNameClash(Map<String, Object> msg, InetAddress ip) {
        if (joined || id.compareTo(str(msg, "id")) < 0) {
            sendDirect("taken", ip, peerPort(msg));
        } else {
            refuse("another peer is joining as " + name + " at the same time");
        }
        return null;
    }

    String onHere(Map<String, Object> msg, InetAddress ip) {
        if (str(msg, "name").equals(name)) {
            return "my name";
        }
        touchPeer(msg, ip);
        return null;
    }

    String onTaken(Map<String, Object> msg, InetAddress ip) {
        if (!str(msg, "name").equals(name)) {
            return "not my name";
        }
        if (joined) {
            return "already joined";
        }
        refuse("the name " + name + " is already used by " + ip.getHostAddress());
        return null;
    }

    String onHeartbeat(Map<String, Object> msg, InetAddress ip) {
        touchPeer(msg, ip);
        return null;
    }

    String onBye(Map<String, Object> msg, InetAddress ip) {
        String peerName = str(msg, "name");
        synchronized (peers) {
            Peer peer = peers.get(peerName);
            if (peer == null || !peer.id().equals(str(msg, "id"))) {
                return "unknown peer";
            }
            peers.remove(peerName);
        }
        say("* " + peerName + " left the chat");
        return null;
    }

    String onMsg(Map<String, Object> msg, InetAddress ip) {
        touchPeer(msg, ip);
        showGeneral(msg);
        return null;
    }

    String onPm(Map<String, Object> msg, InetAddress ip) {
        if (!str(msg, "to").equals(name)) {
            return "not for me";
        }
        touchPeer(msg, ip);
        String sender = str(msg, "name");
        String text;
        try {
            text = decryptPrivate(key, sender, name, str(msg, "nonce"), str(msg, "ct"));
        } catch (DecryptException e) {
            String reason = e.getMessage();
            say("* drop: " + reason + " (private message from " + sender + ")");
            sendDirect("pm_err", ip, peerPort(msg), "to", sender, "reason", reason);
            return reason;
        }
        say("[private] " + sender + ": " + text);
        return null;
    }

    String onPmErr(Map<String, Object> msg, InetAddress ip) {
        if (!str(msg, "to").equals(name)) {
            return "not for me";
        }
        touchPeer(msg, ip);
        say("* " + str(msg, "name") + " could not read your private message (" + str(msg, "reason")
                + "). Check that you both use the same --pass");
        return null;
    }

    void showGeneral(Map<String, Object> msg) {
        say("[general] " + str(msg, "name") + ": " + str(msg, "text"));
    }

    void touchPeer(Map<String, Object> msg, InetAddress ip) {
        String peerName = str(msg, "name");
        if (peerName.equals(name)) {
            return;
        }
        Peer old;
        synchronized (peers) {
            old = peers.get(peerName);
            if (old != null && !old.id().equals(str(msg, "id")) && msg.get("type").equals("hello")) {
                return;
            }
            peers.put(peerName, new Peer(str(msg, "id"), ip, peerPort(msg), System.currentTimeMillis()));
        }
        if (old == null && joined) {
            say("* " + peerName + " joined the chat");
        }
    }

    void removeSilentPeers() {
        long now = System.currentTimeMillis();
        List<String> gone = new ArrayList<>();
        synchronized (peers) {
            peers.forEach((peerName, peer) -> {
                if (now - peer.lastSeen() > PEER_TIMEOUT_MS) {
                    gone.add(peerName);
                }
            });
            gone.forEach(peers::remove);
        }
        for (String peerName : gone) {
            say("* " + peerName + " left the chat");
        }
    }

    void timerLoop() {
        long nextHeartbeat = System.currentTimeMillis() + HEARTBEAT_INTERVAL_MS;
        while (!stopping) {
            try {
                Thread.sleep(TIMER_TICK_MS);
            } catch (InterruptedException e) {
                return;
            }
            if (System.currentTimeMillis() >= nextHeartbeat) {
                sendGroup("heartbeat");
                nextHeartbeat += HEARTBEAT_INTERVAL_MS;
            }
            removeSilentPeers();
        }
    }

    void refuse(String reason) {
        synchronized (stateLock) {
            if (joined || refused.getCount() == 0) {
                return;
            }
            refuseReason = reason;
            refused.countDown();
        }
    }

    boolean join() throws InterruptedException {
        sendGroup("hello");
        refused.await(JOIN_WAIT_MS, TimeUnit.MILLISECONDS);
        synchronized (stateLock) {
            if (refused.getCount() == 0) {
                return false;
            }
            joined = true;
        }
        Thread timer = new Thread(this::timerLoop);
        timer.setDaemon(true);
        timer.start();
        return true;
    }

    String onlineNames() {
        synchronized (peers) {
            return String.join(", ", new TreeMap<>(peers).keySet());
        }
    }

    void inputLoop() throws IOException {
        Charset charset = System.console() != null ? System.console().charset() : Charset.defaultCharset();
        BufferedReader in = new BufferedReader(new InputStreamReader(System.in, charset));
        while (true) {
            synchronized (printLock) {
                System.out.print(PROMPT);
                System.out.flush();
            }
            String line = in.readLine();
            if (line == null) {
                line = "/quit";
            }
            if (!handleLine(line.strip())) {
                return;
            }
        }
    }

    boolean handleLine(String line) {
        if (line.isEmpty()) {
            return true;
        }
        if (line.startsWith("/")) {
            int space = line.indexOf(' ');
            String command = space < 0 ? line : line.substring(0, space);
            String rest = space < 0 ? "" : line.substring(space + 1).strip();
            BiFunction<LanChat, String, Boolean> handler = commands.get(command);
            if (handler == null) {
                say("* Unknown command. Type /help");
                return true;
            }
            return handler.apply(this, rest);
        }
        sendGeneral(line);
        return true;
    }

    boolean textTooLong(String text) {
        int length = textLength(text);
        if (length > MAX_TEXT_CHARS) {
            say("* Message is too long (" + length + " characters, max " + MAX_TEXT_CHARS + ")");
            return true;
        }
        return false;
    }

    boolean datagramTooBig(byte[] data) {
        if (data.length > MAX_DATAGRAM_BYTES) {
            say("* Message is too big to send (" + data.length + " bytes, max " + MAX_DATAGRAM_BYTES + ")");
            return true;
        }
        return false;
    }

    void sendGeneral(String text) {
        if (textTooLong(text)) {
            return;
        }
        byte[] data = build("msg", "text", text);
        if (datagramTooBig(data)) {
            return;
        }
        send(groupSocket, data, group, port, "msg");
    }

    boolean cmdHelp(String rest) {
        say("* Commands: /users, /msg NAME TEXT, /quit. Any other line goes to the general channel.");
        return true;
    }

    boolean cmdUsers(String rest) {
        List<String> rows = new ArrayList<>();
        synchronized (peers) {
            new TreeMap<>(peers).forEach((peerName, peer) ->
                    rows.add("  " + peerName + " " + peer.ip().getHostAddress() + ":" + peer.port()));
        }
        StringBuilder out = new StringBuilder("* Online (" + (rows.size() + 1) + "):\n  " + name + " (you)");
        for (String row : rows) {
            out.append('\n').append(row);
        }
        say(out.toString());
        return true;
    }

    boolean cmdMsg(String rest) {
        int space = rest.indexOf(' ');
        String target = space < 0 ? rest : rest.substring(0, space);
        String text = space < 0 ? "" : rest.substring(space + 1).strip();
        if (target.isEmpty() || text.isEmpty()) {
            say("* Usage: /msg NAME TEXT");
            return true;
        }
        if (textTooLong(text)) {
            return true;
        }
        Peer peer;
        synchronized (peers) {
            peer = peers.get(target);
        }
        if (peer == null) {
            say("* " + target + " is not online. Type /users");
            return true;
        }
        String[] sealed;
        try {
            sealed = encryptPrivate(target, text);
        } catch (GeneralSecurityException e) {
            say("* Cannot encrypt: " + e.getMessage());
            return true;
        }
        byte[] data = build("pm", "to", target, "nonce", sealed[0], "ct", sealed[1]);
        if (datagramTooBig(data)) {
            return true;
        }
        send(directSocket, data, peer.ip(), peer.port(), "pm");
        say("[private to " + target + "] " + text);
        return true;
    }

    boolean cmdQuit(String rest) {
        return false;
    }

    void shutdown() {
        if (joined) {
            sendGroup("bye");
        }
        stopping = true;
        groupSocket.close();
        directSocket.close();
    }

    static final class DatagramLog {
        static final DateTimeFormatter STAMP = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSS");
        final PrintWriter out;

        DatagramLog(Path path) throws IOException {
            Files.createDirectories(path.getParent());
            out = new PrintWriter(new OutputStreamWriter(
                    new FileOutputStream(path.toFile(), true), StandardCharsets.UTF_8), true);
        }

        synchronized void write(String direction, InetAddress ip, int port, String kind, int size, String note) {
            String line = LocalDateTime.now().format(STAMP) + " " + direction + " " + ip.getHostAddress() + ":"
                    + port + " " + kind + " " + size + "B";
            out.println(note.isEmpty() ? line : line + " " + note);
        }
    }

    static final class Json {
        static final int MAX_DEPTH = 32;
        static final Pattern NUMBER = Pattern.compile("-?(0|[1-9][0-9]*)(\\.[0-9]+)?([eE][+-]?[0-9]+)?");
        final String s;
        int i;

        Json(String s) {
            this.s = s;
        }

        static Object parse(String text) {
            Json parser = new Json(text);
            Object value = parser.value(0);
            parser.skipSpace();
            if (parser.i != text.length()) {
                throw new IllegalArgumentException("trailing data");
            }
            return value;
        }

        static String write(Map<String, Object> map) {
            StringBuilder out = new StringBuilder("{");
            for (Map.Entry<String, Object> entry : map.entrySet()) {
                if (out.length() > 1) {
                    out.append(',');
                }
                quote(out, entry.getKey());
                out.append(':');
                if (entry.getValue() instanceof String text) {
                    quote(out, text);
                } else {
                    out.append(entry.getValue());
                }
            }
            return out.append('}').toString();
        }

        static void quote(StringBuilder out, String text) {
            out.append('"');
            for (char c : text.toCharArray()) {
                switch (c) {
                    case '"' -> out.append("\\\"");
                    case '\\' -> out.append("\\\\");
                    case '\n' -> out.append("\\n");
                    case '\r' -> out.append("\\r");
                    case '\t' -> out.append("\\t");
                    default -> {
                        if (c < 0x20) {
                            out.append(String.format("\\u%04x", (int) c));
                        } else {
                            out.append(c);
                        }
                    }
                }
            }
            out.append('"');
        }

        IllegalArgumentException error(String what) {
            return new IllegalArgumentException(what + " at " + i);
        }

        void skipSpace() {
            while (i < s.length() && " \t\r\n".indexOf(s.charAt(i)) >= 0) {
                i++;
            }
        }

        char next() {
            if (i >= s.length()) {
                throw error("unexpected end");
            }
            return s.charAt(i++);
        }

        Object value(int depth) {
            if (depth > MAX_DEPTH) {
                throw error("too deep");
            }
            skipSpace();
            if (i >= s.length()) {
                throw error("unexpected end");
            }
            char c = s.charAt(i);
            if (c == '{') {
                return object(depth);
            }
            if (c == '[') {
                return array(depth);
            }
            if (c == '"') {
                return string();
            }
            if (s.startsWith("true", i)) {
                i += 4;
                return Boolean.TRUE;
            }
            if (s.startsWith("false", i)) {
                i += 5;
                return Boolean.FALSE;
            }
            if (s.startsWith("null", i)) {
                i += 4;
                return null;
            }
            return number();
        }

        Map<String, Object> object(int depth) {
            Map<String, Object> map = new LinkedHashMap<>();
            i++;
            skipSpace();
            if (i < s.length() && s.charAt(i) == '}') {
                i++;
                return map;
            }
            while (true) {
                skipSpace();
                if (i >= s.length() || s.charAt(i) != '"') {
                    throw error("expected key");
                }
                String field = string();
                skipSpace();
                if (next() != ':') {
                    throw error("expected ':'");
                }
                map.put(field, value(depth + 1));
                skipSpace();
                char c = next();
                if (c == '}') {
                    return map;
                }
                if (c != ',') {
                    throw error("expected ',' or '}'");
                }
            }
        }

        List<Object> array(int depth) {
            List<Object> list = new ArrayList<>();
            i++;
            skipSpace();
            if (i < s.length() && s.charAt(i) == ']') {
                i++;
                return list;
            }
            while (true) {
                list.add(value(depth + 1));
                skipSpace();
                char c = next();
                if (c == ']') {
                    return list;
                }
                if (c != ',') {
                    throw error("expected ',' or ']'");
                }
            }
        }

        String string() {
            StringBuilder out = new StringBuilder();
            i++;
            while (true) {
                char c = next();
                if (c == '"') {
                    return out.toString();
                }
                if (c < 0x20) {
                    throw error("control character in string");
                }
                if (c != '\\') {
                    out.append(c);
                    continue;
                }
                char e = next();
                switch (e) {
                    case '"', '\\', '/' -> out.append(e);
                    case 'b' -> out.append('\b');
                    case 'f' -> out.append('\f');
                    case 'n' -> out.append('\n');
                    case 'r' -> out.append('\r');
                    case 't' -> out.append('\t');
                    case 'u' -> out.append(unicodeEscape());
                    default -> throw error("bad escape");
                }
            }
        }

        char unicodeEscape() {
            if (i + 4 > s.length()) {
                throw error("short \\u escape");
            }
            int code = 0;
            for (int k = 0; k < 4; k++) {
                int digit = Character.digit(s.charAt(i + k), 16);
                if (digit < 0) {
                    throw error("bad \\u escape");
                }
                code = code * 16 + digit;
            }
            i += 4;
            return (char) code;
        }

        Object number() {
            Matcher matcher = NUMBER.matcher(s).region(i, s.length());
            if (!matcher.lookingAt()) {
                throw error("unexpected character");
            }
            String text = matcher.group();
            i = matcher.end();
            if (matcher.group(2) == null && matcher.group(3) == null) {
                try {
                    return Long.parseLong(text);
                } catch (NumberFormatException e) {
                    return Double.parseDouble(text);
                }
            }
            return Double.parseDouble(text);
        }
    }

    static void usage(String problem) {
        System.err.println("error: " + problem);
        System.err.println("usage: java LanChat --name NAME --pass PASSPHRASE [--port PORT] [--group GROUP] [--iface IP]");
        System.exit(2);
    }

    public static void main(String[] args) throws Exception {
        System.setProperty("java.net.preferIPv4Stack", "true");
        Map<String, String> options = new HashMap<>(Map.of("--port", String.valueOf(DEFAULT_PORT), "--group", DEFAULT_GROUP));
        for (int k = 0; k < args.length; k += 2) {
            if (!List.of("--name", "--port", "--pass", "--group", "--iface").contains(args[k]) || k + 1 >= args.length) {
                usage("bad argument " + args[k]);
            }
            options.put(args[k], args[k + 1]);
        }
        String name = options.get("--name");
        String passphrase = options.get("--pass");
        if (!isValidName(name)) {
            usage("name must be 1-20 characters: letters, digits, _ or -");
        }
        if (passphrase == null || passphrase.isEmpty()) {
            usage("--pass is required");
        }
        int port = 0;
        try {
            port = Integer.parseInt(options.get("--port"));
        } catch (NumberFormatException e) {
            usage("port must be a number");
        }
        if (port < 1 || port > 65535) {
            usage("port must be 1..65535");
        }
        LanChat chat;
        try {
            InetAddress group = InetAddress.getByName(options.get("--group"));
            NetworkInterface iface = null;
            if (options.containsKey("--iface")) {
                iface = NetworkInterface.getByInetAddress(InetAddress.getByName(options.get("--iface")));
                if (iface == null) {
                    usage("no interface has the address " + options.get("--iface"));
                }
            }
            chat = new LanChat(name, port, passphrase, group, iface);
        } catch (IOException e) {
            System.out.println("* Cannot open the sockets: " + e.getMessage());
            System.exit(1);
            return;
        }
        chat.startReceivers();
        if (!chat.join()) {
            System.out.println("* Cannot join: " + chat.refuseReason + ". Choose another --name.");
            chat.shutdown();
            System.exit(1);
        }
        String others = chat.onlineNames();
        chat.say("* Joined as " + name + " (direct port " + chat.directPort + "). Online: "
                + (others.isEmpty() ? "nobody else yet" : others) + ". Type /help");
        chat.inputLoop();
        chat.shutdown();
        System.exit(0);
    }
}
