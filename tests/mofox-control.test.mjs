import test from "node:test";
import assert from "node:assert/strict";

import {
  normalizeMoFoxRequest,
  postMoFoxMessage,
} from "../mofox-control.js";

test("normalizes one private or group target", () => {
  assert.deepEqual(
    normalizeMoFoxRequest(
      {
        platform: " qq ",
        user_id: " user-1 ",
        text: " hello ",
        reply_to: " msg-1 ",
      },
      100,
    ),
    {
      platform: "qq",
      user_id: "user-1",
      text: " hello ",
      reply_to: "msg-1",
    },
  );
  assert.deepEqual(
    normalizeMoFoxRequest(
      { platform: "qq", group_id: "group-1", text: "hello" },
      100,
    ),
    { platform: "qq", group_id: "group-1", text: "hello" },
  );
});

test("rejects missing or ambiguous targets and oversized text", () => {
  assert.throws(
    () => normalizeMoFoxRequest({ platform: "qq", text: "hello" }, 100),
    /必须且只能指定/,
  );
  assert.throws(
    () =>
      normalizeMoFoxRequest(
        { platform: "qq", user_id: "u1", group_id: "g1", text: "hello" },
        100,
      ),
    /必须且只能指定/,
  );
  assert.throws(
    () =>
      normalizeMoFoxRequest(
        { platform: "qq", user_id: "u1", text: "too long" },
        3,
      ),
    /超过 3 个字符/,
  );
});

test("uses the MoFox token header and returns its send receipt", async () => {
  let seenUrl;
  let seenOptions;
  const receipt = { ok: true, platform: "qq", stream_id: "stream-1" };
  const result = await postMoFoxMessage({
    url: "http://127.0.0.1:8005/api/dsh-adapter/send",
    token: "bridge-secret",
    timeoutMs: 5000,
    request: { platform: "qq", user_id: "u1", text: "hello" },
    fetchImpl: async (url, options) => {
      seenUrl = url;
      seenOptions = options;
      return Response.json(receipt, { status: 200 });
    },
  });

  assert.equal(seenUrl, "http://127.0.0.1:8005/api/dsh-adapter/send");
  assert.equal(seenOptions.method, "POST");
  assert.equal(seenOptions.headers["X-DSH-Bridge-Token"], "bridge-secret");
  assert.deepEqual(JSON.parse(seenOptions.body), {
    platform: "qq",
    user_id: "u1",
    text: "hello",
  });
  assert.deepEqual(result, receipt);
});

test("surfaces a MoFox API refusal to the caller", async () => {
  await assert.rejects(
    postMoFoxMessage({
      url: "http://127.0.0.1:8005/api/dsh-adapter/send",
      request: { platform: "qq", user_id: "u1", text: "hello" },
      fetchImpl: async () =>
        Response.json({ detail: "mutual control is disabled" }, { status: 403 }),
    }),
    /HTTP 403: mutual control is disabled/,
  );
});
