package com.gw.gateway;

import com.gw.config.ConfigService;
import com.gw.config.GatewayConfig;
import com.gw.forward.ContextCompressor;
import com.gw.forward.ForwardEngine;
import com.gw.forward.HedgedExecutor;
import com.gw.policy.PolicyService;
import com.gw.policy.RequestCategoryAnalyzer;
import com.gw.provider.adaptor.Json;
import com.gw.provider.adaptor.ResponsesConverter;
import com.gw.router.RouterService;
import com.gw.stats.StatsService;
import com.gw.util.ClientDetector;
import jakarta.servlet.http.HttpServletResponse;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.web.bind.annotation.*;

import java.io.BufferedReader;
import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.*;

/**
 * OpenAI Responses 原生协议接入层（codex 直连用）。
 *
 * POST /v1/responses → 内部转 OpenAI Chat 格式走既有路由 → Chat SSE 流转回 Responses SSE 事件流
 *（/v1/models、/v1/chat/completions 由 GatewayController 提供）
 *
 * 与 AnthropicController 同构：同一套路由/失败转移/对冲/保活/排队管线。
 * 工具全量透传（ResponsesConverter）：codex 在本地执行工具，网关只做协议翻译——
 * 这条端点存在的意义就是让 codex 能跑真正的多轮编码任务，而非只问答。
 *
 * 鉴权：Authorization: Bearer <gateway-key>
 */
@RestController
public class ResponsesController {

    private static final Logger log = LoggerFactory.getLogger(ResponsesController.class);
    /** 模型不存在时的回落组（与 AnthropicController 一致） */
    private static final String DEFAULT_FALLBACK_MODEL = "free-fast";

    private final ConfigService configService;
    private final RouterService routerService;
    private final PolicyService policyService;
    private final ForwardEngine forwardEngine;
    private final HedgedExecutor hedgedExecutor;
    private final StatsService statsService;
    private final ContextCompressor contextCompressor;
    private final ClientQueueService clientQueueService;
    private final com.gw.policy.RankTraceStore rankTraceStore;
    private final com.gw.policy.SessionAffinity sessionAffinity;

    public ResponsesController(ConfigService configService, RouterService routerService,
                               PolicyService policyService, ForwardEngine forwardEngine,
                               HedgedExecutor hedgedExecutor, StatsService statsService,
                               ContextCompressor contextCompressor,
                               ClientQueueService clientQueueService,
                               com.gw.policy.RankTraceStore rankTraceStore,
                               com.gw.policy.SessionAffinity sessionAffinity) {
        this.configService = configService;
        this.routerService = routerService;
        this.policyService = policyService;
        this.forwardEngine = forwardEngine;
        this.hedgedExecutor = hedgedExecutor;
        this.statsService = statsService;
        this.contextCompressor = contextCompressor;
        this.clientQueueService = clientQueueService;
        this.rankTraceStore = rankTraceStore;
        this.sessionAffinity = sessionAffinity;
    }

    @PostMapping("/v1/responses")
    public void responses(@RequestHeader(value = "Authorization", required = false) String auth,
                          @RequestHeader(value = "X-Gateway-Profile", required = false) String profile,
                          @RequestHeader(value = "User-Agent", required = false) String userAgent,
                          @RequestBody String body,
                          HttpServletResponse response) throws IOException {
        String client = ClientDetector.detect(userAgent);
        com.gw.stats.RequestTrace.start(response);
        if (authError(auth)) {
            logRejected("-", client, profile, "unauthorized 401");
            responsesError(response, 401, "invalid_request_error", "invalid gateway key");
            return;
        }
        Map<String, Object> req;
        try {
            req = Json.parseObject(body);
        } catch (Exception e) {
            logRejected("-", client, profile, "bad_request: 请求体不是合法 JSON");
            responsesError(response, 400, "invalid_request_error", "请求体不是合法 JSON: " + e.getMessage());
            return;
        }
        String model = Json.str(req.get("model"));
        if (model == null || model.isBlank()) {
            logRejected("-", client, profile, "bad_request: model 字段缺失");
            responsesError(response, 400, "invalid_request_error", "model 字段缺失");
            return;
        }
        boolean stream = Json.boolVal(req.get("stream"), false);
        if (!stream) {
            // codex 恒为流式；非流式客户端走 /v1/chat/completions
            logRejected(model, client, profile, "bad_request: /v1/responses 只出流式");
            responsesError(response, 400, "invalid_request_error",
                    "这个网关的 /v1/responses 只出流式：请求体里 stream 必须是 true");
            return;
        }

        // ---- Responses 请求 → OpenAI Chat，走既有路由 ----
        Set<String> customTools = ResponsesConverter.customToolNames(req);
        Map<String, Object> openAiReq = ResponsesConverter.responsesRequestToOpenai(req, model);
        openAiReq.put("model", model);

        String affinityKey = sessionAffinity.keyOf(openAiReq, client, model);
        boolean withImageInput = GatewayController.hasImageInput(openAiReq);
        List<PolicyService.Candidate> candidates = routerService.resolve(model, withImageInput);
        if (candidates.isEmpty() && !model.equals(DEFAULT_FALLBACK_MODEL)) {
            List<PolicyService.Candidate> fb = routerService.resolve(DEFAULT_FALLBACK_MODEL, withImageInput);
            if (!fb.isEmpty()) {
                log.warn("[responses] 模型 {} 不存在，回落默认组 {}", model, DEFAULT_FALLBACK_MODEL);
                candidates = fb;
            }
        }
        if (candidates.isEmpty()) {
            logRejected(model, client, profile, "model_not_found 404");
            responsesError(response, 404, "invalid_request_error", "model: 模型不存在: " + model);
            return;
        }
        String strategy = configService.snapshot().config.getStrategy();
        ContextCompressor.Compressed cmp = contextCompressor.maybeCompress(openAiReq, client);
        if (cmp.compressed()) response.setHeader("X-Gateway-Context-Compressed", "true");
        String requestCategory = RequestCategoryAnalyzer.analyze(openAiReq);
        int estIn = cmp.compressed() ? cmp.tokensAfter() : RequestCategoryAnalyzer.estimateInputTokens(openAiReq);
        PolicyService.RankTrace rt = rankTraceStore.begin(com.gw.stats.RequestTrace.get(), model, client, "/v1/responses");
        List<PolicyService.Scored> ranked = policyService.rank(candidates, strategy, critical(profile), requestCategory,
                estIn, RequestCategoryAnalyzer.requiresTools(openAiReq), client, rt);
        if (rt != null) rankTraceStore.commit(rt);
        if (ranked.isEmpty()) {
            logRejected(model, client, profile, "no_candidate 529" + GatewayController.tierHint(strategy));
            responsesError(response, 529, "invalid_request_error",
                    "所有候选渠道均不可用" + GatewayController.tierHint(strategy) + ": " + model);
            return;
        }
        ranked = sessionAffinity.apply(affinityKey, ranked);

        GatewayConfig.Defaults d = configService.snapshot().config.getDefaults();
        long deadline = System.nanoTime() + (long) d.getTotalBudgetMs() * 1_000_000;

        // 延迟提交 SSE：候选真正吐流才 commit(200)（与 Anthropic 端同理由——提前提交会把
        // 可重试错误降级成"200+流内 error"，codex 对流内错误不重试）
        SseKeepAlive ka = (d.getSseKeepAliveIntervalMs() > 0)
                ? new SseKeepAlive(response, d.getSseKeepAliveIntervalMs()) : null;
        ClientQueueService.QueueToken q = clientQueueService.acquire(client);
        try {
            ForwardEngine.ForwardResult lastFail = null;
            long requestStartMs = System.currentTimeMillis();
            int attemptNo = 0;
            List<PolicyService.Scored> passRanked = ranked;
            final int maxPasses = 2;
            for (int pass = 1; pass <= maxPasses; pass++) {
                int attemptsThisPass = Math.min(Math.max(1, passRanked.size()),
                        Math.min(Math.max(d.getMaxAttempts(), 1), 6));
                for (int i = 0; i < attemptsThisPass && System.nanoTime() < deadline; i++) {
                    attemptNo++;
                    PolicyService.Candidate c = passRanked.get(i).candidate;
                    policyService.tryEnterHalfOpen(c.providerId(), c.model());
                    policyService.acquireInflight(c.providerId(), c.model());
                    policyService.recordChannelUsed(c.providerId(), c.channelId());
                    ForwardEngine.ForwardResult r;
                    boolean holdForStream = false;
                    try {
                        Map<String, Object> forwardReq = new LinkedHashMap<>(openAiReq);
                        int safeMax = policyService.safeMaxOutputTokens(c.providerId(), c.model());
                        if (safeMax > 0) {
                            Object mt = forwardReq.get("max_tokens");
                            int reqMt = mt == null ? 0 : Json.longVal(mt).intValue();
                            if (reqMt == 0 || reqMt > safeMax) forwardReq.put("max_tokens", safeMax);
                        }
                        r = hedgedExecutor.execute(forwardReq, passRanked, i, true, deadline);
                        holdForStream = r.kind == ForwardEngine.ForwardResult.Kind.STREAM;
                    } finally {
                        if (!holdForStream) policyService.releaseInflight(c.providerId(), c.model());
                    }
                    switch (r.kind) {
                        case FAILED -> {
                            policyService.recordFailure(c.providerId(), c.model(), c.channelId(), r.status, r.error, client);
                            sessionAffinity.recordFailure(affinityKey, c);
                            if (r.status == 400 && com.gw.policy.UpstreamErrorClassifier.isContextLengthError(r.error)) {
                                policyService.learnContextTooLong(c.providerId(), c.model(), estIn);
                            }
                            if ((r.status == 429 || r.status == 503) && r.retryAfterSeconds > 0) {
                                policyService.recordRateLimitWithRetryAfter(c.providerId(), c.channelId(), r.retryAfterSeconds);
                            }
                            statsService.logRequest(model, c.providerId(), c.model(), null, null,
                                    null, null, "FAILED", attemptNo, profile, r.error, client, cmp.compressTag(),
                                    null, r.status, null, c.channelId());
                            log.warn("[responses] 转发失败 attempt={} pass={} client={} provider={}/{} status={} err={}",
                                    attemptNo, pass, client, c.providerId(), c.model(), r.status, r.error);
                            lastFail = r;
                        }
                        case SUCCESS -> {
                            // 防御性兜底（stream=true 正常不返回 SUCCESS）：非流式体转 Responses JSON
                            sessionAffinity.recordSuccess(affinityKey, winnerOf(r, c));
                            response.setStatus(200);
                            response.setContentType("application/json");
                            response.setHeader("X-Gateway-Channel", c.providerId() + "/" + c.channelId());
                            writeUtf8(response, Json.write(
                                    ResponsesConverter.openaiResponseToResponses(r.parsedBody, model, customTools)));
                            recordSuccess(winnerOf(r, c), model, r.ttftMs / 1_000_000,
                                    Json.asMap(r.parsedBody.get("usage")), attemptNo, profile,
                                    System.currentTimeMillis() - requestStartMs, client, cmp.compressTag());
                            return;
                        }
                        case STREAM -> {
                            PolicyService.Candidate winner = winnerOf(r, c);
                            sessionAffinity.recordSuccess(affinityKey, winner);
                            try {
                                streamToClient(model, winner, r, attemptNo, profile, client,
                                        openAiReq, response, cmp.compressTag(), ka, customTools, requestStartMs);
                            } finally {
                                policyService.releaseInflight(c.providerId(), c.model());
                            }
                            return;
                        }
                    }
                }
                if (pass >= maxPasses) break;
                long remainingMs = (deadline - System.nanoTime()) / 1_000_000L;
                long backoffMs = GatewayController.patientBackoffMs(lastFail);
                if (backoffMs <= 0 || backoffMs >= remainingMs) break;
                log.info("[responses] 候选首轮全败(可重试)，网关退避 {}ms 后按最新健康度重扫一轮 model={} client={}",
                        backoffMs, model, client);
                try {
                    Thread.sleep(backoffMs);
                } catch (InterruptedException ie) {
                    Thread.currentThread().interrupt();
                    break;
                }
                List<PolicyService.Scored> reRanked = policyService.rank(candidates, strategy, critical(profile),
                        requestCategory, estIn, RequestCategoryAnalyzer.requiresTools(openAiReq), client);
                if (reRanked.isEmpty()) break;
                passRanked = sessionAffinity.apply(affinityKey, reRanked);
            }
            if (lastFail != null && lastFail.status > 0) {
                response.setStatus(lastFail.status);
                response.setContentType("application/json");
                response.setHeader("X-Gateway-Error", "all_attempts_failed");
                writeUtf8(response, lastFail.body == null ? "" : lastFail.body);
                return;
            }
            responsesError(response, 504, "invalid_request_error", "全部候选尝试失败: " + model);
        } finally {
            if (ka != null) ka.stop();
            clientQueueService.release(q);
            com.gw.stats.RequestTrace.clear();
        }
    }

    // ================= SSE：Chat chunk 流 → Responses 事件流 =================

    private void streamToClient(String model, PolicyService.Candidate c,
                                ForwardEngine.ForwardResult r, int attemptNo,
                                String profile, String client, Map<String, Object> req,
                                HttpServletResponse response, String compress, SseKeepAlive ka,
                                Set<String> customTools, long requestStartMs) throws IOException {
        GatewayConfig.Defaults d = configService.snapshot().config.getDefaults();
        long relayStartMs = System.currentTimeMillis();
        if (ka != null) {
            ka.commit();
            ka.start();
        } else {
            response.setStatus(200);
            response.setContentType("text/event-stream");
            response.setCharacterEncoding(StandardCharsets.UTF_8.name());
            response.setHeader("X-Accel-Buffering", "no");
            response.setHeader("Cache-Control", "no-cache");
            response.setHeader("X-Gateway-Channel", c.providerId() + "/" + c.channelId());
            response.setHeader("X-Gateway-Attempt", String.valueOf(attemptNo));
        }

        String firstTokenAt = null;
        long lastRealAt = 0;
        ResponsesConverter.StreamState st = new ResponsesConverter.StreamState(customTools);
        java.io.OutputStream out = ka != null ? ka.guarded() : response.getOutputStream();
        try (r.streamReader; out) {
            String pending = r.firstLine;
            while (true) {
                String line;
                if (pending != null) { line = pending; pending = null; }
                else {
                    long win = lastRealAt == 0 ? d.getStreamHeartbeatTimeoutMs() : d.getFirstTokenHeartbeatTimeoutMs();
                    String next = pollLine(r.streamReader, win);
                    if (next == HEARTBEAT_TIMEOUT) {
                        long now = System.currentTimeMillis();
                        long silentMs = now - (lastRealAt == 0 ? relayStartMs : lastRealAt);
                        log.warn("[responses] 流中心跳超时（{}ms 无事件），掐断 {}/{}",
                                silentMs, c.providerId(), c.model());
                        statsService.logRequest(model, c.providerId(), c.model(), (int) (r.ttftMs / 1_000_000),
                                (int) (now - requestStartMs), null, null, "STREAM_TIMEOUT", attemptNo, profile, "heartbeat timeout", client,
                                compress, null, null, null, c.channelId());
                        policyService.recordFailure(c.providerId(), c.model(), c.channelId(), 0, "stream heartbeat timeout", client);
                        abortStream(out, st, model, silentMs);
                        return;
                    }
                    if (next == null) break;   // 上游 EOF
                    line = next;
                }
                long now = System.currentTimeMillis();
                boolean isKeepAliveLine = line.isBlank() || line.startsWith(":");
                List<String> events = isKeepAliveLine
                        ? List.of() : ResponsesConverter.openaiChunkToResponsesEvents(line, st, model);
                if (events.isEmpty()) {
                    long win = lastRealAt == 0 ? d.getStreamHeartbeatTimeoutMs() : d.getFirstTokenHeartbeatTimeoutMs();
                    long silentMs = now - (lastRealAt == 0 ? relayStartMs : lastRealAt);
                    if (silentMs > win) {
                        log.warn("[responses] 流内长时间无真内容（keep-alive 行续命 {}ms），掐断 {}/{}",
                                silentMs, c.providerId(), c.model());
                        statsService.logRequest(model, c.providerId(), c.model(), (int) (r.ttftMs / 1_000_000),
                                (int) (now - requestStartMs), null, null, "STREAM_TIMEOUT", attemptNo, profile, "no real content window exceeded", client,
                                compress, null, null, null, c.channelId());
                        policyService.recordFailure(c.providerId(), c.model(), c.channelId(), 0, "stream no real content timeout", client);
                        abortStream(out, st, model, silentMs);
                        return;
                    }
                    continue;
                }
                lastRealAt = now;
                if (firstTokenAt == null) firstTokenAt = String.valueOf(now - relayStartMs);
                boolean completed = st.finished;
                for (String e : events) {
                    String framed = e.endsWith("\n\n") ? e : e.endsWith("\n") ? e + "\n" : e + "\n\n";
                    out.write(framed.getBytes(StandardCharsets.UTF_8));
                }
                out.flush();
                if (completed) break;   // response.completed 已写出（completed 事件含 usage，无需再补采）
            }
            // 上游 EOF 没给 [DONE]：补收尾（转换器用累计 usage 出 completed）
            if (!st.finished) {
                for (String e : ResponsesConverter.finalizeEvents(st, model)) {
                    out.write((e.endsWith("\n\n") ? e : e + "\n").getBytes(StandardCharsets.UTF_8));
                }
                out.flush();
            }
            Long ttft = firstTokenAt == null ? null
                    : ForwardEngine.streamTtftMs(r, Long.parseLong(firstTokenAt));
            Map<String, Object> usage = st.usageAcc.isEmpty() ? null : st.usageAcc;
            recordSuccess(c, model, ttft, usage, attemptNo, profile,
                    System.currentTimeMillis() - requestStartMs, client, compress);
        } catch (IOException e) {
            log.warn("[responses] 客户端断开(流式) {}/{}: {}", c.providerId(), c.model(), e.getMessage());
            statsService.logRequest(model, c.providerId(), c.model(), null,
                    (int) (System.currentTimeMillis() - requestStartMs), null, null, "CLIENT_ABORTED", attemptNo, profile, e.getMessage(), client,
                    compress, null, null, null, c.channelId());
        }
    }

    private static final String HEARTBEAT_TIMEOUT = new String("gw-heartbeat-timeout");

    /** 掐断已提交(200)的流：按协议发 response.failed，让 codex 明确报错/重试而非静默早停 */
    private void abortStream(java.io.OutputStream out, ResponsesConverter.StreamState st, String model, long silentMs) {
        if (st.finished) return;
        try {
            for (String e : ResponsesConverter.abortFrames(st, model,
                    "网关静默 " + silentMs + "ms 未收到上游新内容，已中断本次流式响应（本轮未完成，请重试）")) {
                out.write((e.endsWith("\n\n") ? e : e + "\n").getBytes(StandardCharsets.UTF_8));
            }
            out.flush();
        } catch (IOException ignore) {
        }
    }

    /** 带超时的 readLine；超时 HEARTBEAT_TIMEOUT / EOF null（与 Anthropic 端同一实现） */
    private static String pollLine(BufferedReader reader, long timeoutMs) {
        long deadline = System.currentTimeMillis() + timeoutMs;
        try {
            while (true) {
                if (reader.ready()) return reader.readLine();
                long remain = deadline - System.currentTimeMillis();
                if (remain <= 0) return HEARTBEAT_TIMEOUT;
                Thread.sleep(Math.min(25, remain));
            }
        } catch (IOException e) {
            return null;
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return HEARTBEAT_TIMEOUT;
        }
    }

    private static PolicyService.Candidate winnerOf(ForwardEngine.ForwardResult r, PolicyService.Candidate fallback) {
        if (r.providerId == null) return fallback;
        if (r.providerId.equals(fallback.providerId()) && r.channelId != null
                && r.channelId.equals(fallback.channelId())) return fallback;
        return new PolicyService.Candidate(r.providerId, r.model, r.channelId, fallback.weight(), fallback.groupPriority());
    }

    private void recordSuccess(PolicyService.Candidate c, String model, Long ttftMs,
                               Map<String, Object> usage, int attempts, String profile, long totalMs,
                               String client, String compress) {
        Long in = null, out = null;
        if (usage != null) {
            in = Json.longVal(usage.get("prompt_tokens"));
            out = Json.longVal(usage.get("completion_tokens"));
        }
        policyService.recordSuccess(c.providerId(), c.model(), c.channelId(),
                ttftMs, in, out, false, client, totalMs);
        statsService.logRequest(model, c.providerId(), c.model(),
                ttftMs == null ? null : ttftMs.intValue(),
                (int) totalMs, in, out, "OK", attempts, profile, null, client,
                compress, null, null, null, c.channelId());
    }

    private boolean authError(String auth) {
        String key = null;
        if (auth != null && auth.startsWith("Bearer ")) key = auth.substring(7).trim();
        if (key == null) return true;
        String hash = ConfigService.sha256(key);
        return !configService.snapshot().gatewayKeyHashes.containsKey(hash);
    }

    private void responsesError(HttpServletResponse response, int status, String type, String message) throws IOException {
        response.setStatus(status);
        response.setContentType("application/json");
        writeUtf8(response, Json.write(Json.obj("error", Json.obj("message", message, "type", type, "param", null, "code", type))));
    }

    private void logRejected(String model, String client, String profile, String reason) {
        statsService.logRequest(model == null || model.isBlank() ? "-" : model, null, null,
                null, null, null, null, "REJECTED", 0, profile, reason, client,
                null, null, GatewayController.rejectStatus(reason), null, null);
    }

    private static boolean critical(String profile) {
        return "critical".equalsIgnoreCase(profile);
    }

    private void writeUtf8(HttpServletResponse response, String text) throws IOException {
        response.setCharacterEncoding(StandardCharsets.UTF_8.name());
        response.getOutputStream().write(text.getBytes(StandardCharsets.UTF_8));
    }
}
