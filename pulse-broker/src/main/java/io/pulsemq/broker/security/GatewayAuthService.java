package io.pulsemq.broker.security;

import io.netty.handler.codec.http.FullHttpRequest;
import io.netty.handler.codec.http.HttpHeaderNames;
import io.netty.handler.codec.http.QueryStringDecoder;
import io.netty.util.AttributeKey;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.*;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Token/API-key authentication and least-privilege per-topic ACL authorization service
 * for PulseMQ's HTTP, SSE, and WebSocket gateway.
 */
public class GatewayAuthService {

    public static final AttributeKey<Principal> CHANNEL_PRINCIPAL_KEY =
            AttributeKey.valueOf("pulsemq.gateway.principal");

    public static final String HEADER_API_KEY = "X-API-Key";

    public record Principal(
            String name,
            Map<String, Set<Permission>> topicAcls,
            Set<Permission> globalPermissions
    ) {
        public Principal {
            Map<String, Set<Permission>> copiedAcls = new HashMap<>();
            if (topicAcls != null) {
                for (Map.Entry<String, Set<Permission>> e : topicAcls.entrySet()) {
                    copiedAcls.put(e.getKey(), Set.copyOf(e.getValue()));
                }
            }
            topicAcls = Collections.unmodifiableMap(copiedAcls);
            globalPermissions = globalPermissions == null ? Set.of() : Set.copyOf(globalPermissions);
        }

        public boolean hasPermission(Permission permission, String topic) {
            if (globalPermissions.contains(permission)) {
                return true;
            }
            Set<Permission> wildcardPerms = topicAcls.get("*");
            if (wildcardPerms != null && wildcardPerms.contains(permission)) {
                return true;
            }
            if (topic == null) {
                return false;
            }
            Set<Permission> exactPerms = topicAcls.get(topic);
            if (exactPerms != null && exactPerms.contains(permission)) {
                return true;
            }
            for (Map.Entry<String, Set<Permission>> entry : topicAcls.entrySet()) {
                String pattern = entry.getKey();
                if (pattern.endsWith("*") && pattern.length() > 1) {
                    String prefix = pattern.substring(0, pattern.length() - 1);
                    if (topic.startsWith(prefix) && entry.getValue().contains(permission)) {
                        return true;
                    }
                }
            }
            return false;
        }
    }

    private record StoredCredential(byte[] tokenHash, Principal principal) {}

    private volatile boolean enabled;
    private final Map<String, StoredCredential> credentials = new ConcurrentHashMap<>();

    public GatewayAuthService() {
        this(false);
    }

    public GatewayAuthService(boolean enabled) {
        this.enabled = enabled;
    }

    public boolean isEnabled() {
        return enabled;
    }

    public void setEnabled(boolean enabled) {
        this.enabled = enabled;
    }

    public void registerToken(
            String rawToken,
            String principalName,
            Map<String, Set<Permission>> topicAcls,
            Set<Permission> globalPermissions
    ) {
        if (rawToken == null || rawToken.isBlank()) {
            throw new IllegalArgumentException("API token cannot be blank");
        }
        if (principalName == null || principalName.isBlank()) {
            throw new IllegalArgumentException("Principal name cannot be blank");
        }
        byte[] hash = sha256(rawToken);
        String key = HexFormat.of().formatHex(hash);
        credentials.put(key, new StoredCredential(hash, new Principal(principalName, topicAcls, globalPermissions)));
    }

    public void revokeToken(String rawToken) {
        if (rawToken == null) return;
        credentials.remove(HexFormat.of().formatHex(sha256(rawToken)));
    }

    public int credentialCount() {
        return credentials.size();
    }

    /**
     * Parses semicolon-separated ACL specs from config/env, e.g.:
     * "tok-prod=producer:PRODUCE@orders,PRODUCE@events;tok-admin=admin:*@*"
     * Supports `*@*` shorthand for full admin/produce/consume permissions.
     */
    public void loadFromSpec(String spec) {
        if (spec == null || spec.isBlank()) return;
        for (String entry : spec.split(";")) {
            String trimmed = entry.trim();
            if (trimmed.isEmpty()) continue;
            int eq = trimmed.indexOf('=');
            if (eq <= 0) {
                throw new IllegalArgumentException("Invalid API key spec entry: " + trimmed);
            }
            String token = trimmed.substring(0, eq).trim();
            String rest = trimmed.substring(eq + 1).trim();
            int colon = rest.indexOf(':');
            if (colon <= 0) {
                throw new IllegalArgumentException("Missing principal name in spec: " + trimmed);
            }
            String principalName = rest.substring(0, colon).trim();
            String rulesRaw = rest.substring(colon + 1).trim();

            Map<String, Set<Permission>> topicAcls = new HashMap<>();
            Set<Permission> globalPerms = EnumSet.noneOf(Permission.class);

            for (String rule : rulesRaw.split(",")) {
                String r = rule.trim();
                if (r.isEmpty()) continue;
                int at = r.indexOf('@');
                String permStr = (at >= 0 ? r.substring(0, at) : r).trim().toUpperCase(Locale.ROOT);
                String target = (at >= 0 ? r.substring(at + 1) : "*").trim();

                Set<Permission> perms = "*".equals(permStr)
                        ? EnumSet.allOf(Permission.class)
                        : EnumSet.of(Permission.valueOf(permStr));

                if ("*".equals(target)) {
                    globalPerms.addAll(perms);
                } else {
                    topicAcls.computeIfAbsent(target, k -> EnumSet.noneOf(Permission.class)).addAll(perms);
                }
            }
            registerToken(token, principalName, topicAcls, globalPerms);
        }
    }

    public Optional<Principal> authenticate(String rawToken) {
        if (rawToken == null || rawToken.isBlank()) {
            return Optional.empty();
        }
        byte[] candidateHash = sha256(rawToken);
        for (StoredCredential cred : credentials.values()) {
            if (MessageDigest.isEqual(candidateHash, cred.tokenHash())) {
                return Optional.of(cred.principal());
            }
        }
        return Optional.empty();
    }

    public Optional<Principal> authenticateRequest(FullHttpRequest req, QueryStringDecoder qsd) {
        String rawToken = extractToken(req, qsd);
        return authenticate(rawToken);
    }

    public static String extractToken(FullHttpRequest req, QueryStringDecoder qsd) {
        String authHeader = req.headers().get(HttpHeaderNames.AUTHORIZATION);
        if (authHeader != null && authHeader.regionMatches(true, 0, "Bearer ", 0, 7)) {
            return authHeader.substring(7).trim();
        }
        String apiKey = req.headers().get(HEADER_API_KEY);
        if (apiKey != null && !apiKey.isBlank()) {
            return apiKey.trim();
        }
        if (qsd != null) {
            List<String> qp = qsd.parameters().get("token");
            if (qp != null && !qp.isEmpty() && !qp.get(0).isBlank()) {
                return qp.get(0).trim();
            }
            List<String> qpAlt = qsd.parameters().get("apiKey");
            if (qpAlt != null && !qpAlt.isEmpty() && !qpAlt.get(0).isBlank()) {
                return qpAlt.get(0).trim();
            }
        }
        return null;
    }

    private static byte[] sha256(String raw) {
        try {
            return MessageDigest.getInstance("SHA-256").digest(raw.getBytes(StandardCharsets.UTF_8));
        } catch (NoSuchAlgorithmException e) {
            throw new IllegalStateException("SHA-256 not available", e);
        }
    }
}
