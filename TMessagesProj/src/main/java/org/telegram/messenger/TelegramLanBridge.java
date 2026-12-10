package org.telegram.messenger;

import android.content.Context;
import android.content.SharedPreferences;
import android.os.Handler;
import android.os.HandlerThread;
import android.util.Log;

import org.json.JSONArray;
import org.json.JSONObject;
import org.telegram.tgnet.TLRPC;

import java.text.SimpleDateFormat;
import java.util.Date;
import java.util.HashSet;
import java.util.Locale;
import java.util.Set;
import java.util.TimeZone;

import okhttp3.OkHttpClient;
import okhttp3.Request;
import okhttp3.Response;
import okhttp3.WebSocket;
import okhttp3.WebSocketListener;

/**
 * TelegramLanBridge — push tin nhắn Telegram từ Nekogram về PC qua WebSocket LAN.
 *
 * Dùng OkHttp WebSocket (đã có trong project).
 *
 * Cấu hình:
 *   - pcHost: IP của PC trong LAN (mặc định 192.168.1.199)
 *   - pcPort: port WebSocket trên PC (mặc định 7788)
 *   - enabled: bật/tắt bridge (mặc định true)
 *   - listenGroups: tên nhóm cần push (rỗng = push tất cả)
 */
public class TelegramLanBridge extends WebSocketListener {

    private static final String TAG = "TelegramLanBridge";
    private static final String PREFS_NAME = "lan_bridge_prefs";
    private static final String PREF_HOST = "pc_host";
    private static final String PREF_PORT = "pc_port";
    private static final String PREF_ENABLED = "enabled";
    private static final String PREF_LISTEN_GROUPS = "listen_groups";

    private static volatile TelegramLanBridge instance;

    private WebSocket webSocket;
    private OkHttpClient httpClient;
    private Handler bgHandler;
    private String pcHost = "192.168.1.199";
    private int pcPort = 7788;
    private boolean enabled = true;
    private Set<String> listenGroups = new HashSet<>();
    private Context appContext;
    private boolean reconnecting = false;

    private TelegramLanBridge() {}

    public static TelegramLanBridge getInstance() {
        if (instance == null) {
            synchronized (TelegramLanBridge.class) {
                if (instance == null) instance = new TelegramLanBridge();
            }
        }
        return instance;
    }

    public void init(Context context) {
        appContext = context.getApplicationContext();
        loadPrefs();
        httpClient = new OkHttpClient();
        HandlerThread thread = new HandlerThread("TelegramLanBridge");
        thread.start();
        bgHandler = new Handler(thread.getLooper());
        if (enabled) connect();
    }

    private void loadPrefs() {
        SharedPreferences prefs = appContext.getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE);
        pcHost = prefs.getString(PREF_HOST, "192.168.1.199");
        pcPort = prefs.getInt(PREF_PORT, 7788);
        enabled = prefs.getBoolean(PREF_ENABLED, true);
        listenGroups = new HashSet<>(prefs.getStringSet(PREF_LISTEN_GROUPS, new HashSet<>()));
        Log.d(TAG, "Config: host=" + pcHost + " port=" + pcPort + " enabled=" + enabled);
    }

    public void saveConfig(String host, int port, boolean isEnabled, Set<String> groups) {
        pcHost = host;
        pcPort = port;
        enabled = isEnabled;
        listenGroups = groups;
        SharedPreferences.Editor editor = appContext
                .getSharedPreferences(PREFS_NAME, Context.MODE_PRIVATE).edit();
        editor.putString(PREF_HOST, host);
        editor.putInt(PREF_PORT, port);
        editor.putBoolean(PREF_ENABLED, isEnabled);
        editor.putStringSet(PREF_LISTEN_GROUPS, groups);
        editor.apply();
        if (enabled) connect(); else disconnect();
    }

    private void connect() {
        if (httpClient == null) return;
        bgHandler.post(() -> {
            try {
                reconnecting = false;
                Request request = new Request.Builder()
                        .url("ws://" + pcHost + ":" + pcPort)
                        .build();
                webSocket = httpClient.newWebSocket(request, this);
            } catch (Exception e) {
                Log.e(TAG, "Kết nối thất bại: " + e.getMessage());
                scheduleReconnect();
            }
        });
    }

    private void disconnect() {
        if (webSocket != null) {
            webSocket.close(1000, "disabled");
            webSocket = null;
        }
    }

    private void scheduleReconnect() {
        if (reconnecting || !enabled) return;
        reconnecting = true;
        bgHandler.postDelayed(() -> {
            reconnecting = false;
            if (enabled) connect();
        }, 5000);
    }

    // OkHttp WebSocketListener callbacks
    @Override
    public void onOpen(WebSocket webSocket, Response response) {
        Log.i(TAG, "✅ Đã kết nối tới PC: " + pcHost + ":" + pcPort);
    }

    @Override
    public void onFailure(WebSocket webSocket, Throwable t, Response response) {
        Log.w(TAG, "Mất kết nối: " + t.getMessage() + " — thử lại sau 5s");
        this.webSocket = null;
        scheduleReconnect();
    }

    @Override
    public void onClosed(WebSocket webSocket, int code, String reason) {
        Log.w(TAG, "WebSocket đóng: " + reason);
        this.webSocket = null;
        if (enabled) scheduleReconnect();
    }

    /**
     * Gọi từ NotificationsController khi có tin nhắn mới.
     */
    public void onNewMessage(TLRPC.Message message, long chatId, String groupName) {
        if (!enabled || webSocket == null) return;
        if (message == null) return;
        if (chatId == 0) return;

        // Lọc theo nhóm nếu có cấu hình
        if (!listenGroups.isEmpty()) {
            String chatKey = String.valueOf(chatId);
            if (!listenGroups.contains(chatKey) && !listenGroups.contains(groupName)) {
                return;
            }
        }

        try {
            JSONObject payload = new JSONObject();
            payload.put("type", "source");
            payload.put("source", groupName != null && !groupName.isEmpty() ? groupName : String.valueOf(chatId));
            payload.put("id", message.id);
            payload.put("chat_id", chatId);
            payload.put("raw_text", message.message != null ? message.message : "");

            // Entities
            if (message.entities != null && !message.entities.isEmpty()) {
                JSONArray entities = new JSONArray();
                for (TLRPC.MessageEntity entity : message.entities) {
                    JSONObject e = new JSONObject();
                    e.put("offset", entity.offset);
                    e.put("length", entity.length);
                    e.put("type", entity.getClass().getSimpleName());
                    if (entity instanceof TLRPC.TL_messageEntityTextUrl) {
                        e.put("url", ((TLRPC.TL_messageEntityTextUrl) entity).url);
                    }
                    entities.put(e);
                }
                payload.put("entities", entities);
            }

            // Date ISO 8601
            SimpleDateFormat iso = new SimpleDateFormat("yyyy-MM-dd'T'HH:mm:ss'Z'", Locale.US);
            iso.setTimeZone(TimeZone.getTimeZone("UTC"));
            payload.put("date", iso.format(new Date((long) message.date * 1000L)));

            final String text = payload.toString();
            final WebSocket ws = webSocket;
            if (ws != null) {
                ws.send(text);
                Log.d(TAG, "[SENT] msg#" + message.id + " → PC (" + groupName + ")");
            }
        } catch (Exception e) {
            Log.e(TAG, "Lỗi serialize/gửi: " + e.getMessage());
        }
    }

    public boolean isConnected() {
        return webSocket != null;
    }

    public boolean isEnabled() {
        return enabled;
    }
}
