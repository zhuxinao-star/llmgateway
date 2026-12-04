package com.gw.provider.adaptor;

import java.util.*;

/**
 * OpenAI Responses ⇄ OpenAI Chat 双向转换器（接入侧）。
 *
 * 用途：codex 等 Responses 协议客户端直连网关 → 内部转 OpenAI Chat 格式走既有路由
 * → 响应/流式转回 Responses SSE 事件流。
 * 与 AnthropicConverter（Claude Code 接入）同构：请求转换 + 有状态流转换 + 收尾/掐断帧。
 *
 * 关键点：Responses 的 tools 全量透传为 Chat function 工具（codex 在本地执行工具，
 * 网关只做协议翻译，绝不剥工具——这是 codex 能"真干活"的根）。freeform（custom）
 * 工具转成单 string 参数的 function，模型侧仍走标准 tool_calls 回环。
 */
public class ResponsesConverter {

    private ResponsesConverter() {}

    // ================= 请求：Responses → OpenAI Chat =================

    /** 请求里 type=custom 的工具名集合（流式收尾时要按它把 tool_calls 转回 custom_tool_call 项） */
    public static Set<String> customToolNames(Map<String, Object> in) {
        Set<String> names = new HashSet<>();
        List<Object> tools = Json.asList(in.get("tools"));
        if (tools != null) {
            for (Object o : tools) {
                Map<String, Object> t = Json.asMap(o);
                if (t != null && "custom".equals(Json.str(t.get("type")))) {
                    String n = Json.str(t.get("name"));
                    if (n != null && !n.isBlank()) names.add(n);
                }
            }
        }
        return names;
    }

    @SuppressWarnings("unchecked")
    public static Map<String, Object> responsesRequestToOpenai(Map<String, Object> in, String model) {
        Map<String, Object> out = new LinkedHashMap<>();
        out.put("model", model);
        Object mot = in.get("max_output_tokens");
        out.put("max_tokens", mot == null ? 16384 : mot);
        out.put("stream", true);

        List<Object> msgs = new ArrayList<>();
        String instructions = Json.str(in.get("instructions"));
        if (instructions != null && !instructions.isBlank()) {
            msgs.add(Json.obj("role", "system", "content", instructions));
        }

        Object inputObj = in.get("input");
        List<Object> items;
        if (inputObj instanceof String s) {
            msgs.add(Json.obj("role", "user", "content", s));
            items = List.of();
        } else if (inputObj == null) {
            items = List.of();
        } else {
            items = Json.asList(inputObj);
        }

        // 散装的 function_call/custom_tool_call 要挂到"最近一条 assistant 消息"上
        // （OpenAI 严格要求 tool 结果紧跟 assistant(tool_calls)；codex 的历史是扁平 item 流，
        //  文本 message 与 function_call 是同一轮的两个 item，chat 里必须合成一条 assistant）
        Map<String, Object> lastAssistant = null;
        int genSeq = 0;
        if (items != null) {
            for (Object o : items) {
                Map<String, Object> item = Json.asMap(o);
                if (item == null) continue;
                String type = Json.str(item.get("type"));
                if (type == null || type.isBlank()) type = "message";
                switch (type) {
                    case "message" -> {
                        String role = Json.str(item.get("role"));
                        if (role == null || role.isBlank()) role = "user";
                        String chatRole = "developer".equals(role) ? "system" : role;
                        Object content = contentToChat(item.get("content"));
                        if ("assistant".equals(chatRole)) {
                            lastAssistant = Json.obj("role", "assistant", "content", content);
                            msgs.add(lastAssistant);
                        } else {
                            lastAssistant = null;
                            msgs.add(Json.obj("role", chatRole, "content", content));
                        }
                    }
                    case "function_call", "custom_tool_call", "local_shell_call" -> {
                        String callId = Json.str(item.get("call_id"));
                        if (callId == null || callId.isBlank()) callId = "call_gw_" + (++genSeq);
                        String name = Json.str(item.get("name"));
                        String args;
                        if ("local_shell_call".equals(type)) {
                            // 本地 shell 调用（我们的转换不会产出，防御性兜底）：拼回 shell 命令 JSON
                            if (name == null || name.isBlank()) name = "shell";
                            args = Json.write(item.get("action") == null ? Json.obj() : item.get("action"));
                        } else if ("custom_tool_call".equals(type)) {
                            args = Json.write(Json.obj("input", item.get("input") == null ? "" : item.get("input")));
                        } else {
                            args = Json.str(item.get("arguments"));
                            if (args == null || args.isBlank()) args = "{}";
                        }
                        if (name == null || name.isBlank()) name = "unknown_tool";
                        Map<String, Object> tc = Json.obj("id", callId, "type", "function",
                                "function", Json.obj("name", name, "arguments", args));
                        if (lastAssistant == null) {
                            lastAssistant = Json.obj("role", "assistant", "content", "");
                            msgs.add(lastAssistant);
                        }
                        List<Object> tcs = Json.asList(lastAssistant.get("tool_calls"));
                        if (tcs == null) {
                            tcs = new ArrayList<>();
                            lastAssistant.put("tool_calls", tcs);
                        }
                        tcs.add(tc);
                    }
                    case "function_call_output", "custom_tool_call_output" -> {
                        lastAssistant = null;   // tool 结果之后再有调用必须另起 assistant
                        String callId = Json.str(item.get("call_id"));
                        Object output = item.get("output");
                        String outStr = output instanceof String s ? s
                                : output == null ? "" : Json.write(output);
                        msgs.add(Json.obj("role", "tool",
                                "tool_call_id", callId == null ? "" : callId, "content", outStr));
                    }
                    case "reasoning" -> { /* chat 无处安放，跳过（不丢用户内容） */ }
                    default -> { }
                }
            }
        }
        if (msgs.isEmpty()) msgs.add(Json.obj("role", "user", "content", ""));
        out.put("messages", msgs);

        // tools：function 透传；custom（freeform）降级为单 string 参数 function
        List<Object> tools = Json.asList(in.get("tools"));
        if (tools != null && !tools.isEmpty()) {
            List<Object> outTools = new ArrayList<>();
            for (Object o : tools) {
                Map<String, Object> t = Json.asMap(o);
                if (t == null) continue;
                String tt = Json.str(t.get("type"));
                if ("function".equals(tt)) {
                    Map<String, Object> fn = Json.obj("name", t.get("name"),
                            "description", t.get("description") == null ? "" : t.get("description"));
                    Object params = t.get("parameters");
                    fn.put("parameters", params == null ? Json.obj("type", "object", "properties", Json.obj()) : params);
                    outTools.add(Json.obj("type", "function", "function", fn));
                } else if ("custom".equals(tt)) {
                    Map<String, Object> fn = Json.obj("name", t.get("name"),
                            "description", (t.get("description") == null ? "" : t.get("description"))
                                    + "（输入为自由文本，直接给出完整操作内容）",
                            "parameters", Json.obj("type", "object",
                                    "properties", Json.obj("input", Json.obj("type", "string")),
                                    "required", Json.arr("input")));
                    outTools.add(Json.obj("type", "function", "function", fn));
                }
                // local_shell / web_search 等网关不背书的能力：跳过，模型自然不会调用
            }
            if (!outTools.isEmpty()) out.put("tools", outTools);
        }

        Object tc = in.get("tool_choice");
        if (tc instanceof String s) {
            if ("auto".equals(s) || "none".equals(s) || "required".equals(s)) out.put("tool_choice", s);
        } else if (tc instanceof Map<?, ?> tcm) {
            String tct = Json.str(((Map<String, Object>) tcm).get("type"));
            String nm = Json.str(((Map<String, Object>) tcm).get("name"));
            if (("function".equals(tct) || "custom".equals(tct)) && nm != null) {
                out.put("tool_choice", Json.obj("type", "function", "function", Json.obj("name", nm)));
            } else if ("allowed_tools".equals(tct)) {
                out.put("tool_choice", "auto");
            }
        }
        if (in.get("parallel_tool_calls") instanceof Boolean b) out.put("parallel_tool_calls", b);
        if (in.get("temperature") != null) out.put("temperature", in.get("temperature"));
        if (in.get("top_p") != null) out.put("top_p", in.get("top_p"));
        return out;
    }

    /** Responses content（string 或 part 数组）→ chat content（string；带图时为数组） */
    private static Object contentToChat(Object content) {
        if (content == null) return "";
        if (content instanceof String s) return s;
        List<Object> parts = Json.asList(content);
        if (parts == null) return String.valueOf(content);
        StringBuilder text = new StringBuilder();
        List<Object> chatParts = new ArrayList<>();
        boolean hasImage = false;
        for (Object o : parts) {
            Map<String, Object> p = Json.asMap(o);
            if (p == null) continue;
            String pt = Json.str(p.get("type"));
            if ("input_image".equals(pt)) {
                hasImage = true;
                chatParts.add(Json.obj("type", "image_url", "image_url",
                        Json.obj("url", p.get("image_url") == null ? "" : p.get("image_url"))));
            } else if ("input_text".equals(pt) || "output_text".equals(pt) || "text".equals(pt)
                    || "refusal".equals(pt)) {
                Object tx = p.get("text") == null ? p.get("refusal") : p.get("text");
                if (tx == null) tx = "";
                text.append(tx);
                chatParts.add(Json.obj("type", "text", "text", tx));
            }
        }
        if (!hasImage) return text.toString();
        // 有图：文本 + 图片混合数组（codex 发图时 text part 可能缺席，也要给出空文本占位）
        if (text.length() == 0) chatParts.add(0, Json.obj("type", "text", "text", ""));
        return chatParts;
    }

    // ================= 非流式响应：OpenAI Chat → Responses（防御性兜底） =================

    /** 正常链路只走流式（codex 恒 stream=true）；万一管线返回非流式体，也转出合法 Responses JSON */
    public static Map<String, Object> openaiResponseToResponses(Map<String, Object> r, String requestModel,
                                                                Set<String> customTools) {
        long now = System.currentTimeMillis() / 1000;
        String respId = "resp_" + Long.toHexString(System.nanoTime());
        List<Object> output = new ArrayList<>();
        if (r != null) {
            List<Object> choices = Json.asList(r.get("choices"));
            if (choices != null && !choices.isEmpty()) {
                Map<String, Object> msg = Json.asMap(Json.asMap(choices.get(0)).get("message"));
                if (msg != null) {
                    String text = msg.get("content") instanceof String s ? s : "";
                    if (!text.isEmpty()) {
                        output.add(Json.obj("type", "message", "id", "msg_1", "status", "completed",
                                "role", "assistant",
                                "content", Json.arr(Json.obj("type", "output_text", "text", text, "annotations", Json.arr()))));
                    }
                    List<Object> tcs = Json.asList(msg.get("tool_calls"));
                    int seq = 1;
                    if (tcs != null) {
                        for (Object o : tcs) {
                            Map<String, Object> tcm = Json.asMap(o);
                            if (tcm == null) continue;
                            Map<String, Object> fn = Json.asMap(tcm.get("function"));
                            String name = fn == null ? "" : Json.str(fn.get("name"));
                            String args = fn == null ? "{}" : Json.str(fn.get("arguments"));
                            if (args == null || args.isBlank()) args = "{}";
                            if (customTools != null && customTools.contains(name)) {
                                String input = extractCustomInput(args);
                                output.add(Json.obj("type", "custom_tool_call", "id", "ctc_" + seq,
                                        "status", "completed", "call_id", tcm.get("id"),
                                        "name", name, "input", input));
                            } else {
                                output.add(Json.obj("type", "function_call", "id", "fc_" + seq,
                                        "status", "completed", "call_id", tcm.get("id"),
                                        "name", name, "arguments", args));
                            }
                            seq++;
                        }
                    }
                }
            }
        }
        Map<String, Object> usage = r == null ? null : Json.asMap(r.get("usage"));
        return Json.obj("id", respId, "object", "response", "created_at", now,
                "status", "completed", "model", requestModel,
                "output", output, "error", null, "incomplete_details", null,
                "usage", usageToResponses(usage));
    }

    /** custom 工具的 chat arguments（{"input":"..."}）→ 自由文本；解析失败退回原文 */
    static String extractCustomInput(String args) {
        if (args == null || args.isBlank()) return "";
        try {
            Map<String, Object> m = Json.parseObject(args);
            Object input = m.get("input");
            if (input instanceof String s) return s;
            return input == null ? "" : Json.write(input);
        } catch (Exception e) {
            return args;
        }
    }

    static Map<String, Object> usageToResponses(Map<String, Object> usage) {
        long in = usage == null || usage.get("prompt_tokens") == null ? 0 : Json.longVal(usage.get("prompt_tokens"));
        long out = usage == null || usage.get("completion_tokens") == null ? 0 : Json.longVal(usage.get("completion_tokens"));
        Map<String, Object> cached = usage == null ? null : Json.asMap(usage.get("prompt_tokens_details"));
        return Json.obj("input_tokens", in,
                "input_tokens_details", Json.obj("cached_tokens", cached == null || cached.get("cached_tokens") == null ? 0 : cached.get("cached_tokens")),
                "output_tokens", out,
                "output_tokens_details", Json.obj("reasoning_tokens", 0),
                "total_tokens", in + out);
    }

    // ================= 流式：Chat chunk → Responses 事件（有状态） =================

    /** 每个流式请求一个实例 */
    public static class StreamState {
        public final String responseId = "resp_" + Long.toHexString(System.nanoTime());
        public final long createdAt = System.currentTimeMillis() / 1000;
        public boolean started = false;       // 已发 response.created
        public boolean finished = false;      // 已发 completed/failed（防重复收尾）
        public boolean itemsClosed = false;   // finish_reason 已关过所有项
        public int outputIndex = 0;
        public int itemSeq = 0;
        // 当前文本项（同一时刻至多一个：chat 增量先文本后工具，交错时开新项）
        public boolean msgOpen = false;
        public String msgItemId = null;
        public final StringBuilder msgText = new StringBuilder();
        // 并行工具槽：key 上游带 index 用 "n"+index，否则 "#"+id；无 id/index 并入 lastToolKey
        public final LinkedHashMap<String, ToolSlot> toolSlots = new LinkedHashMap<>();
        public String lastToolKey = null;
        public final List<Object> doneItems = new ArrayList<>();
        public long outputTokens = 0;
        public final Map<String, Object> usageAcc = new LinkedHashMap<>();
        public final Set<String> customTools;

        public StreamState(Set<String> customTools) {
            this.customTools = customTools == null ? Set.of() : customTools;
        }

        public static class ToolSlot {
            public int outputIndex;
            public String itemId;
            public String callId = "";
            public String name = "";
            public boolean custom = false;
            public boolean added = false;
            public final StringBuilder args = new StringBuilder();
        }
    }

    /** 收尾前关掉当前文本项 + 所有未关的工具项，返回事件行 */
    public static List<String> closeOpenItems(StreamState st) {
        List<String> out = new ArrayList<>();
        if (st.msgOpen) out.addAll(closeMessageItem(st));
        for (StreamState.ToolSlot s : st.toolSlots.values()) {
            if (s.added) out.addAll(closeToolItem(st, s));
        }
        st.itemsClosed = true;
        return out;
    }

    /** [DONE]/EOF 收尾：关项 + response.completed（finished 防重复）。usage 取自累加值。 */
    public static List<String> finalizeEvents(StreamState st, String model) {
        List<String> out = new ArrayList<>();
        if (st.finished) return out;
        st.finished = true;
        if (!st.itemsClosed) out.addAll(closeOpenItems(st));
        Map<String, Object> resp = baseResponse(st, model, "completed");
        resp.put("output", new ArrayList<>(st.doneItems));
        resp.put("usage", usageToResponses(st.usageAcc.isEmpty() ? null : st.usageAcc));
        out.add("event: response.completed\ndata: " + Json.write(Json.obj("type", "response.completed", "response", resp)) + "\n");
        return out;
    }

    /** 网关主动掐断已提交(200)的流：发 response.failed——绝不能谎报 completed，否则客户端
     *  把半截流当"这轮答完了"（与 AnthropicConverter.abortFrames 同一教训）。 */
    public static List<String> abortFrames(StreamState st, String model, String message) {
        List<String> out = new ArrayList<>();
        if (st.finished) return out;
        st.finished = true;
        if (!st.itemsClosed) out.addAll(closeOpenItems(st));
        Map<String, Object> resp = baseResponse(st, model, "failed");
        resp.put("error", Json.obj("code", "stream_aborted", "message", message));
        out.add("event: response.failed\ndata: " + Json.write(Json.obj("type", "response.failed", "response", resp)) + "\n");
        return out;
    }

    private static Map<String, Object> baseResponse(StreamState st, String model, String status) {
        Map<String, Object> resp = Json.obj("id", st.responseId, "object", "response",
                "created_at", st.createdAt, "status", status, "model", model,
                "error", null, "incomplete_details", null, "usage", null);
        return resp;
    }

    private static List<String> closeMessageItem(StreamState st) {
        List<String> out = new ArrayList<>();
        String text = st.msgText.toString();
        out.add("event: response.output_text.done\ndata: " + Json.write(Json.obj(
                "type", "response.output_text.done", "item_id", st.msgItemId,
                "output_index", st.outputIndex - 1, "content_index", 0, "text", text)) + "\n");
        out.add("event: response.content_part.done\ndata: " + Json.write(Json.obj(
                "type", "response.content_part.done", "item_id", st.msgItemId,
                "output_index", st.outputIndex - 1, "content_index", 0,
                "part", Json.obj("type", "output_text", "text", text, "annotations", Json.arr()))) + "\n");
        Map<String, Object> item = Json.obj("type", "message", "id", st.msgItemId,
                "status", "completed", "role", "assistant",
                "content", Json.arr(Json.obj("type", "output_text", "text", text, "annotations", Json.arr())));
        out.add("event: response.output_item.done\ndata: " + Json.write(Json.obj(
                "type", "response.output_item.done", "output_index", st.outputIndex - 1, "item", item)) + "\n");
        st.doneItems.add(item);
        st.msgOpen = false;
        st.msgItemId = null;
        return out;
    }

    private static List<String> closeToolItem(StreamState st, StreamState.ToolSlot s) {
        List<String> out = new ArrayList<>();
        String full = s.args.toString();
        if (s.custom) {
            String input = ResponsesConverter.extractCustomInput(full);
            out.add("event: response.custom_tool_call_input.done\ndata: " + Json.write(Json.obj(
                    "type", "response.custom_tool_call_input.done", "item_id", s.itemId,
                    "output_index", s.outputIndex, "input", input)) + "\n");
            Map<String, Object> item = Json.obj("type", "custom_tool_call", "id", s.itemId,
                    "status", "completed", "call_id", s.callId, "name", s.name, "input", input);
            out.add("event: response.output_item.done\ndata: " + Json.write(Json.obj(
                    "type", "response.output_item.done", "output_index", s.outputIndex, "item", item)) + "\n");
            st.doneItems.add(item);
        } else {
            out.add("event: response.function_call_arguments.done\ndata: " + Json.write(Json.obj(
                    "type", "response.function_call_arguments.done", "item_id", s.itemId,
                    "output_index", s.outputIndex, "arguments", full)) + "\n");
            Map<String, Object> item = Json.obj("type", "function_call", "id", s.itemId,
                    "status", "completed", "call_id", s.callId, "name", s.name, "arguments", full);
            out.add("event: response.output_item.done\ndata: " + Json.write(Json.obj(
                    "type", "response.output_item.done", "output_index", s.outputIndex, "item", item)) + "\n");
            st.doneItems.add(item);
        }
        s.added = false;
        return out;
    }

    private static void ensureStarted(StreamState st, String model, List<String> out) {
        if (st.started) return;
        st.started = true;
        Map<String, Object> resp = baseResponse(st, model, "in_progress");
        resp.put("output", Json.arr());
        out.add("event: response.created\ndata: " + Json.write(Json.obj("type", "response.created", "response", resp)) + "\n");
        out.add("event: response.in_progress\ndata: " + Json.write(Json.obj("type", "response.in_progress", "response", resp)) + "\n");
    }

    private static List<String> openMessageItem(StreamState st) {
        List<String> out = new ArrayList<>();
        st.msgItemId = "msg_" + (++st.itemSeq);
        int idx = st.outputIndex++;
        Map<String, Object> item = Json.obj("type", "message", "id", st.msgItemId,
                "status", "in_progress", "role", "assistant", "content", Json.arr());
        out.add("event: response.output_item.added\ndata: " + Json.write(Json.obj(
                "type", "response.output_item.added", "output_index", idx, "item", item)) + "\n");
        out.add("event: response.content_part.added\ndata: " + Json.write(Json.obj(
                "type", "response.content_part.added", "item_id", st.msgItemId,
                "output_index", idx, "content_index", 0,
                "part", Json.obj("type", "output_text", "text", "", "annotations", Json.arr()))) + "\n");
        st.msgOpen = true;
        return out;
    }

    private static List<String> openToolItem(StreamState st, StreamState.ToolSlot s) {
        List<String> out = new ArrayList<>();
        s.itemId = (s.custom ? "ctc_" : "fc_") + (++st.itemSeq);
        int idx = st.outputIndex++;
        s.outputIndex = idx;
        Map<String, Object> item = s.custom
                ? Json.obj("type", "custom_tool_call", "id", s.itemId, "status", "in_progress",
                        "call_id", s.callId, "name", s.name, "input", "")
                : Json.obj("type", "function_call", "id", s.itemId, "status", "in_progress",
                        "call_id", s.callId, "name", s.name, "arguments", "");
        out.add("event: response.output_item.added\ndata: " + Json.write(Json.obj(
                "type", "response.output_item.added", "output_index", idx, "item", item)) + "\n");
        s.added = true;
        return out;
    }

    /**
     * OpenAI Chat SSE 行（data: {...} 或 data: [DONE]）→ Responses SSE 事件行列表。
     * 每条只含 "event: xxx\ndata: {...}\n"；分隔空行由写出方补齐。
     */
    public static List<String> openaiChunkToResponsesEvents(String chatLine, StreamState st, String model) {
        if (chatLine == null || chatLine.isBlank()) return List.of();
        String t = chatLine.strip();
        if (!t.startsWith("data:")) return List.of();
        String payload = t.substring(5).strip();
        if ("[DONE]".equals(payload)) {
            return finalizeEvents(st, model);
        }
        Map<String, Object> chunk;
        try {
            chunk = Json.parseObject(payload);
        } catch (Exception e) {
            return List.of();
        }
        List<String> out = new ArrayList<>();
        ensureStarted(st, model, out);

        // 任何 chunk 上的 usage 都接住（DeepSeek 等在末尾 usage chunk 给，choices 为空）
        Object uObj = chunk.get("usage");
        if (uObj instanceof Map<?, ?> um) {
            @SuppressWarnings("unchecked")
            Map<String, Object> umm = (Map<String, Object>) um;
            if (umm.get("prompt_tokens") != null) st.usageAcc.put("prompt_tokens", umm.get("prompt_tokens"));
            if (umm.get("completion_tokens") != null) st.outputTokens = Json.longVal(umm.get("completion_tokens"));
        }

        List<Object> choices = Json.asList(chunk.get("choices"));
        if (choices == null || choices.isEmpty()) return out;
        Map<String, Object> choice = Json.asMap(choices.get(0));
        Map<String, Object> delta = Json.asMap(choice.get("delta"));

        if (delta != null) {
            // 文本增量（reasoning_content 这层跳过：codex 把它当独立 reasoning 项，我们没有其内容也不影响正确性）
            Object c = delta.get("content");
            if (c instanceof String s && !s.isEmpty()) {
                if (!st.msgOpen) {
                    // 文本插在工具之后（少见）：先关掉未关工具项再开新文本项
                    for (StreamState.ToolSlot slot : st.toolSlots.values()) {
                        if (slot.added) out.addAll(closeToolItem(st, slot));
                    }
                    out.addAll(openMessageItem(st));
                }
                st.msgText.append(s);
                out.add("event: response.output_text.delta\ndata: " + Json.write(Json.obj(
                        "type", "response.output_text.delta", "item_id", st.msgItemId,
                        "output_index", st.outputIndex - 1, "content_index", 0, "delta", s)) + "\n");
            }
            // 工具调用增量：按 index/id 归槽（并行多工具、增量不带 id、交错重复 id 三种上游行为）
            List<Object> toolCalls = Json.asList(delta.get("tool_calls"));
            if (toolCalls != null && !toolCalls.isEmpty()) {
                for (Object o : toolCalls) {
                    Map<String, Object> tc = Json.asMap(o);
                    if (tc == null) continue;
                    Map<String, Object> fn = Json.asMap(tc.get("function"));
                    String id = Json.str(tc.get("id"));
                    if (id == null) id = "";
                    String key = null;
                    StreamState.ToolSlot slot = null;
                    if (tc.get("index") instanceof Number n) {
                        key = "n" + n.intValue();
                        StreamState.ToolSlot s = st.toolSlots.get(key);
                        if (s != null && (id.isEmpty() || id.equals(s.callId))) slot = s;
                    }
                    if (slot == null && !id.isEmpty()) {
                        for (Map.Entry<String, StreamState.ToolSlot> e : st.toolSlots.entrySet()) {
                            if (id.equals(e.getValue().callId)) { slot = e.getValue(); key = e.getKey(); break; }
                        }
                        if (slot == null && key == null) key = "#" + id;
                    } else if (slot == null && key == null && st.lastToolKey != null) {
                        key = st.lastToolKey;
                        slot = st.toolSlots.get(key);
                    }
                    if (slot == null) {
                        // 新工具：先关文本项再开工具项
                        if (st.msgOpen) out.addAll(closeMessageItem(st));
                        if (key == null) key = "#noname" + st.toolSlots.size();
                        slot = new StreamState.ToolSlot();
                        slot.callId = id.isEmpty() ? "call_gw_" + st.toolSlots.size() : id;
                        slot.name = fn == null ? "" : Json.str(fn.get("name"));
                        if (slot.name == null) slot.name = "";
                        slot.custom = st.customTools.contains(slot.name);
                        st.toolSlots.put(key, slot);
                        out.addAll(openToolItem(st, slot));
                    }
                    st.lastToolKey = key;
                    String argsDelta = null;
                    Object argObj = fn == null ? null : fn.get("arguments");
                    if (argObj instanceof String s && !s.isEmpty()) argsDelta = s;
                    else if (argObj instanceof Map || argObj instanceof List) argsDelta = Json.write(argObj);
                    if (argsDelta != null) {
                        slot.args.append(argsDelta);
                        if (slot.custom) {
                            out.add("event: response.custom_tool_call_input.delta\ndata: " + Json.write(Json.obj(
                                    "type", "response.custom_tool_call_input.delta", "item_id", slot.itemId,
                                    "output_index", slot.outputIndex, "input_delta", argsDelta)) + "\n");
                        } else {
                            out.add("event: response.function_call_arguments.delta\ndata: " + Json.write(Json.obj(
                                    "type", "response.function_call_arguments.delta", "item_id", slot.itemId,
                                    "output_index", slot.outputIndex, "delta", argsDelta)) + "\n");
                        }
                    }
                }
            }
        }

        // finish_reason：只关项，completed 等 [DONE]（usage chunk 在其前后到达均已被累加）
        // sensenova 等每条内容 chunk 都带 "finish_reason":""（空串占位）——空串不算终止。
        Object frObj = choice.get("finish_reason");
        String fr = frObj == null ? null : String.valueOf(frObj);
        if (fr != null && !fr.isBlank() && !st.itemsClosed) {
            out.addAll(closeOpenItems(st));
        }
        return out;
    }
}
