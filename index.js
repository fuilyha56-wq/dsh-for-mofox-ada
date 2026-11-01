/**
 * DSH-side half of the optional two-way control bridge.
 *
 * The MoFox-side endpoint remains disabled until its own mutual_control.enabled
 * setting is turned on. Keeping this plugin independently disabled by default
 * means neither side grants a send capability merely because this package was
 * installed.
 */
import z from "@deepseek-ai/schemastery";
import { defineTool } from "@deepseek-ai/dsh-tools";
import { normalizeMoFoxRequest, postMoFoxMessage } from "./mofox-control.js";

export const name = "dsh-for-mofox-ada";
export const inject = ["tools"];

export const Config = z.object({
  enabled: z.boolean().default(false),
  mofoxSendUrl: z
    .string()
    .default("http://127.0.0.1:8005/api/dsh-adapter/send"),
  sharedToken: z.string().default(""),
  timeoutMs: z.number().min(1000).max(60000).default(10000),
  maxTextCharacters: z.number().min(1).max(100000).default(12000),
});

const TOOL_OUTPUT = {
  schema: { type: "string" },
  render: (_args, value) => [{ type: "text", text: value }],
};

export function apply(ctx, config) {
  if (!config.enabled) return;

  let sendUrl;
  try {
    sendUrl = new URL(config.mofoxSendUrl);
  } catch {
    throw new Error("mofoxSendUrl 必须是有效的 HTTP(S) URL");
  }
  if (sendUrl.protocol !== "http:" && sendUrl.protocol !== "https:") {
    throw new Error("mofoxSendUrl 只允许 HTTP 或 HTTPS");
  }

  ctx.tools.register(
    defineTool({
      name: "mofox_send",
      description:
        "通过 Neo-MoFox 的原生消息发送接口向指定平台用户或群组发送文本。" +
        "仅当用户要求发送或通知时调用；必须提供 platform、text，以及 user_id 或 group_id 之一。",
      parameters: {
        platform: {
          type: "string",
          required: true,
          description: "Neo-MoFox 中已启用的平台名，例如 qq、onebot 或 dsh。",
        },
        user_id: {
          type: "string",
          description: "私聊收件人 ID；与 group_id 二选一。",
        },
        group_id: {
          type: "string",
          description: "群组 ID；与 user_id 二选一。",
        },
        text: {
          type: "string",
          required: true,
          description: "要发送的文本内容。",
        },
        reply_to: {
          type: "string",
          description: "可选的平台消息 ID，用于回复指定消息。",
        },
      },
      output: TOOL_OUTPUT,
      async execute(args) {
        const request = normalizeMoFoxRequest(args, config.maxTextCharacters);
        const result = await postMoFoxMessage({
          url: sendUrl.href,
          token: config.sharedToken,
          timeoutMs: config.timeoutMs,
          request,
        });
        return `Neo-MoFox 已接受消息发送请求：${JSON.stringify(result)}`;
      },
    }),
  );
}
