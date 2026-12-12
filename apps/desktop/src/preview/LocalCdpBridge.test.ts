// oxlint-disable effecttsgo/node-builtin-import -- Test exercises real loopback HTTP/WebSocket CDP server.
import * as NodeHttp from "node:http";
import * as NodeEvents from "node:events";
import { describe, expect, it } from "@effect/vitest";

import { startLocalCdpHttpServer, type CdpTargetDebugger } from "./LocalCdpBridge.ts";

class FakeDebugger extends NodeEvents.EventEmitter implements CdpTargetDebugger {
  readonly calls: Array<{
    readonly method: string;
    readonly params?: Record<string, unknown>;
    readonly sessionId?: string;
  }> = [];

  subscribe(handlers: {
    readonly onMessage: (method: string, params: unknown, sessionId?: string) => void;
    readonly onDetach: () => void;
  }): () => void {
    const onMessage = (_event: unknown, method: string, params: unknown, sessionId?: string) => {
      handlers.onMessage(method, params, sessionId);
    };
    const onDetach = () => {
      handlers.onDetach();
    };
    this.on("message", onMessage);
    this.on("detach", onDetach);
    return () => {
      this.off("message", onMessage);
      this.off("detach", onDetach);
    };
  }

  async sendCommand(method: string, commandParams?: Record<string, unknown>, sessionId?: string) {
    this.calls.push({
      method,
      ...(commandParams === undefined ? {} : { params: commandParams }),
      ...(sessionId === undefined ? {} : { sessionId }),
    });
    if (method === "Page.getFrameTree") {
      return { frameTree: { frame: { id: "main", url: "https://example.com/login" } } };
    }
    if (method === "Runtime.evaluate") {
      return { result: { type: "string", value: "https://example.com" } };
    }
    throw new Error(`Unsupported command: ${method}`);
  }
}

const httpGet = (
  port: number,
  path: string,
  headers?: Record<string, string>,
): Promise<{ readonly status: number; readonly body: string }> =>
  new Promise((resolve, reject) => {
    const req = NodeHttp.request(
      { host: "127.0.0.1", port, path, method: "GET", headers },
      (res) => {
        const chunks: Array<Buffer> = [];
        res.on("data", (chunk: Buffer) => chunks.push(chunk));
        res.on("end", () =>
          resolve({ status: res.statusCode ?? 0, body: Buffer.concat(chunks).toString("utf8") }),
        );
      },
    );
    req.on("error", reject);
    req.end();
  });

describe("LocalCdpBridge", () => {
  it("lists preview targets, blocks cross-origin/DNS-rebinding requests, and proxies CDP over WebSocket", async () => {
    const debuggee = new FakeDebugger();
    const server = await startLocalCdpHttpServer(0, {
      appVersion: "0.1.16",
      listTargets: async () => [
        {
          id: "tab-1",
          tabId: "tab-1",
          title: "Sign in",
          url: "https://example.com/login",
        },
      ],
      acquireDebugger: async (targetId) => {
        if (targetId !== "tab-1") throw new Error("Not found");
        return debuggee;
      },
    });

    try {
      const version = await httpGet(server.port, "/json/version");
      expect(version.status).toBe(200);
      expect(JSON.parse(version.body)).toMatchObject({
        Browser: "T3 Code Preview/0.1.16",
        "Protocol-Version": "1.3",
      });

      const list = await httpGet(server.port, "/json/list");
      expect(list.status).toBe(200);
      const targets = JSON.parse(list.body) as Array<Record<string, unknown>>;
      expect(targets).toEqual([
        {
          description: "",
          id: "tab-1",
          title: "Sign in",
          type: "page",
          url: "https://example.com/login",
          webSocketDebuggerUrl: `ws://127.0.0.1:${server.port}/devtools/page/tab-1`,
        },
      ]);

      const crossOrigin = await httpGet(server.port, "/json/list", {
        Origin: "https://evil.example",
      });
      expect(crossOrigin.status).toBe(403);

      const rebind = await httpGet(server.port, "/json/list", {
        Host: "evil.example",
      });
      expect(rebind.status).toBe(403);

      const ws = new WebSocket(`ws://127.0.0.1:${server.port}/devtools/page/tab-1`);
      const messages: Array<Record<string, unknown>> = [];
      await new Promise<void>((resolve, reject) => {
        ws.addEventListener("open", () => resolve());
        ws.addEventListener("error", () => reject(new Error("WebSocket failed to open")));
      });

      const nextMessage = () =>
        new Promise<Record<string, unknown>>((resolve) => {
          const onMessage = (event: MessageEvent) => {
            ws.removeEventListener("message", onMessage);
            const parsed = JSON.parse(String(event.data)) as Record<string, unknown>;
            messages.push(parsed);
            resolve(parsed);
          };
          ws.addEventListener("message", onMessage);
        });

      const firstReply = nextMessage();
      ws.send(JSON.stringify({ id: 1, method: "Page.getFrameTree", params: {} }));
      expect(await firstReply).toEqual({
        id: 1,
        result: { frameTree: { frame: { id: "main", url: "https://example.com/login" } } },
      });

      const eventPromise = nextMessage();
      debuggee.emit("message", {}, "Page.loadEventFired", { timestamp: 123 }, "");
      expect(await eventPromise).toEqual({
        method: "Page.loadEventFired",
        params: { timestamp: 123 },
      });

      const errorPromise = nextMessage();
      ws.send(JSON.stringify({ id: 2, method: "Unknown.cmd" }));
      expect(await errorPromise).toEqual({
        id: 2,
        error: { code: -32000, message: "Unsupported command: Unknown.cmd" },
      });

      const blockedPromise = nextMessage();
      ws.send(
        JSON.stringify({ id: 3, method: "Target.attachToTarget", params: { targetId: "app" } }),
      );
      expect(await blockedPromise).toEqual({
        id: 3,
        error: { code: -32601, message: "Target.attachToTarget is not available on this bridge" },
      });

      expect(debuggee.calls.map((call) => call.method)).toEqual([
        "Page.getFrameTree",
        "Unknown.cmd",
      ]);

      ws.close();
      await new Promise<void>((resolve) => {
        ws.addEventListener("close", () => resolve());
      });
      expect(debuggee.listenerCount("message")).toBe(0);
    } finally {
      await server.close();
    }
  });
});
