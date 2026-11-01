/** Pure validation and HTTP call helpers for the DSH-to-MoFox tool. */

export function normalizeMoFoxRequest(args, maxTextCharacters) {
  if (!args || typeof args !== "object" || Array.isArray(args)) {
    throw new TypeError("工具参数必须是对象");
  }
  const platform = typeof args.platform === "string" ? args.platform.trim() : "";
  const text = typeof args.text === "string" ? args.text : "";
  const userId = typeof args.user_id === "string" ? args.user_id.trim() : "";
  const groupId = typeof args.group_id === "string" ? args.group_id.trim() : "";
  if (!platform) throw new TypeError("platform 不能为空");
  if (!text.trim()) throw new TypeError("text 不能为空");
  if (text.length > maxTextCharacters) {
    throw new TypeError(`text 超过 ${maxTextCharacters} 个字符`);
  }
  if (Boolean(userId) === Boolean(groupId)) {
    throw new TypeError("必须且只能指定 user_id 或 group_id");
  }

  const request = { platform, text };
  if (userId) request.user_id = userId;
  if (groupId) request.group_id = groupId;
  if (typeof args.reply_to === "string" && args.reply_to.trim()) {
    request.reply_to = args.reply_to.trim();
  }
  return request;
}

export async function postMoFoxMessage({
  url,
  token = "",
  timeoutMs = 10000,
  request,
  fetchImpl = fetch,
}) {
  const headers = { "content-type": "application/json" };
  if (token) headers["X-DSH-Bridge-Token"] = token;
  const response = await fetchImpl(url, {
    method: "POST",
    headers,
    body: JSON.stringify(request),
    signal: AbortSignal.timeout(timeoutMs),
  });
  let body;
  try {
    body = await response.json();
  } catch {
    body = {};
  }
  if (!response.ok) {
    const detail = typeof body.detail === "string" ? body.detail : response.statusText;
    throw new Error(`Neo-MoFox send API 返回 HTTP ${response.status}: ${detail}`);
  }
  return body;
}
