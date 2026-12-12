// oxlint-disable effecttsgo/node-builtin-import -- Loopback HTTP/WebSocket CDP bridge for preview tabs.
import * as NodeCrypto from "node:crypto";
import * as NodeHttp from "node:http";
import type * as NodeStream from "node:stream";
import type { DesktopPreviewCdpConfigInput, DesktopPreviewCdpState } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Ref from "effect/Ref";
import * as Semaphore from "effect/Semaphore";

import * as DesktopEnvironment from "../app/DesktopEnvironment.ts";
import * as DesktopAppSettings from "../settings/DesktopAppSettings.ts";
import * as DesktopBrowserHost from "./DesktopBrowserHost.ts";
import * as PreviewManager from "./Manager.ts";

const WS_MAGIC_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";
const MAX_WS_PAYLOAD_BYTES = 32 * 1024 * 1024;
const LOOPBACK_HOST_PATTERN = /^(?:127\.0\.0\.1|localhost|\[::1\])(?::\d{1,5})?$/i;
// Target and Browser domain commands on an Electron page debugger are not scoped to that page,
// so only the commands that manage the page's own child sessions pass through.
const ALLOWED_TARGET_METHODS = new Set(["Target.setAutoAttach", "Target.detachFromTarget"]);

const isBlockedCdpMethod = (method: string): boolean =>
  (method.startsWith("Target.") && !ALLOWED_TARGET_METHODS.has(method)) ||
  method.startsWith("Browser.");

export interface CdpTargetDebugger {
  readonly sendCommand: (
    method: string,
    commandParams?: Record<string, unknown>,
    sessionId?: string,
  ) => Promise<unknown>;
  readonly subscribe: (handlers: {
    readonly onMessage: (method: string, params: unknown, sessionId?: string) => void;
    readonly onDetach: () => void;
  }) => () => void;
}

export interface LocalCdpBridgeTargets {
  readonly appVersion: string;
  readonly listTargets: () => Promise<ReadonlyArray<PreviewManager.PreviewCdpTarget>>;
  readonly acquireDebugger: (targetId: string) => Promise<CdpTargetDebugger>;
}

export interface RunningLocalCdpServer {
  readonly port: number;
  readonly close: () => Promise<void>;
}

const isAllowedLoopbackRequest = (req: NodeHttp.IncomingMessage): boolean => {
  const origin = req.headers.origin;
  if (typeof origin === "string" && origin.trim().length > 0) return false;
  const host = req.headers.host;
  if (typeof host === "string" && !LOOPBACK_HOST_PATTERN.test(host.trim())) return false;
  return true;
};

const encodeWsFrame = (opcode: number, payload: Buffer): Buffer => {
  const length = payload.length;
  let header: Buffer;
  if (length < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | opcode;
    header[1] = length;
  } else if (length < 65_536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | opcode;
    header[1] = 126;
    header.writeUInt16BE(length, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | opcode;
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(length), 2);
  }
  return Buffer.concat([header, payload]);
};

const sendWsText = (socket: NodeStream.Duplex, text: string) => {
  if (socket.destroyed || !socket.writable) return;
  socket.write(encodeWsFrame(0x1, Buffer.from(text, "utf8")));
};

const sendWsClose = (socket: NodeStream.Duplex, code = 1000) => {
  if (socket.destroyed || !socket.writable) return;
  const payload = Buffer.alloc(2);
  payload.writeUInt16BE(code, 0);
  socket.write(encodeWsFrame(0x8, payload));
  socket.end();
};

const rejectUpgrade = (socket: NodeStream.Duplex, status: number, message: string) => {
  if (!socket.destroyed && socket.writable) {
    socket.write(
      `HTTP/1.1 ${status} ${message}\r\nConnection: close\r\nContent-Type: text/plain\r\nContent-Length: ${Buffer.byteLength(message)}\r\n\r\n${message}`,
    );
  }
  socket.destroy();
};

interface ParsedCdpRequest {
  readonly id: number;
  readonly method: string;
  readonly params?: Record<string, unknown>;
  readonly sessionId?: string;
}

const parseCdpRequest = (raw: string): ParsedCdpRequest | null => {
  try {
    const parsed: unknown = JSON.parse(raw);
    if (typeof parsed !== "object" || parsed === null) return null;
    const candidate = parsed as Record<string, unknown>;
    if (typeof candidate["id"] !== "number" || typeof candidate["method"] !== "string") {
      return null;
    }
    const params =
      typeof candidate["params"] === "object" &&
      candidate["params"] !== null &&
      !Array.isArray(candidate["params"])
        ? (candidate["params"] as Record<string, unknown>)
        : undefined;
    const sessionId =
      typeof candidate["sessionId"] === "string" ? candidate["sessionId"] : undefined;
    return {
      id: candidate["id"],
      method: candidate["method"],
      ...(params === undefined ? {} : { params }),
      ...(sessionId === undefined ? {} : { sessionId }),
    };
  } catch {
    return null;
  }
};

export const startLocalCdpHttpServer = (
  port: number,
  targets: LocalCdpBridgeTargets,
): Promise<RunningLocalCdpServer> =>
  new Promise((resolve, reject) => {
    const sockets = new Set<NodeStream.Duplex>();
    let closed = false;
    const server = NodeHttp.createServer((req, res) => {
      if (!isAllowedLoopbackRequest(req)) {
        res.writeHead(403, { "Content-Type": "text/plain" });
        res.end("Forbidden");
        return;
      }
      if (req.method !== "GET") {
        res.writeHead(405, { "Content-Type": "text/plain" });
        res.end("Method Not Allowed");
        return;
      }
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      const address = server.address();
      const boundPort = typeof address === "object" && address !== null ? address.port : port;

      if (pathname === "/json/version") {
        const body = JSON.stringify({
          Browser: `T3 Code Preview/${targets.appVersion}`,
          "Protocol-Version": "1.3",
          "User-Agent": `T3Code-Preview/${targets.appVersion}`,
        });
        res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
        res.end(body);
        return;
      }

      if (pathname === "/json" || pathname === "/json/list") {
        void targets
          .listTargets()
          .then((list) => {
            const payload = list.map((item) => ({
              description: "",
              id: item.id,
              title: item.title,
              type: "page",
              url: item.url,
              webSocketDebuggerUrl: `ws://127.0.0.1:${boundPort}/devtools/page/${encodeURIComponent(item.id)}`,
            }));
            res.writeHead(200, { "Content-Type": "application/json; charset=utf-8" });
            res.end(JSON.stringify(payload));
          })
          .catch((error: unknown) => {
            res.writeHead(500, { "Content-Type": "text/plain" });
            res.end(error instanceof Error ? error.message : String(error));
          });
        return;
      }

      res.writeHead(404, { "Content-Type": "text/plain" });
      res.end("Not Found");
    });

    server.on("upgrade", (req, socket, head) => {
      if (!isAllowedLoopbackRequest(req)) {
        rejectUpgrade(socket, 403, "Forbidden");
        return;
      }
      const wsKey = req.headers["sec-websocket-key"];
      const upgradeHeader = req.headers.upgrade;
      if (
        typeof wsKey !== "string" ||
        wsKey.trim().length === 0 ||
        typeof upgradeHeader !== "string" ||
        upgradeHeader.toLowerCase() !== "websocket"
      ) {
        rejectUpgrade(socket, 400, "Bad Request");
        return;
      }
      const pathname = new URL(req.url ?? "/", "http://127.0.0.1").pathname;
      const prefix = "/devtools/page/";
      if (!pathname.startsWith(prefix)) {
        rejectUpgrade(socket, 404, "Not Found");
        return;
      }
      const targetId = decodeURIComponent(pathname.slice(prefix.length));
      if (targetId.length === 0) {
        rejectUpgrade(socket, 404, "Not Found");
        return;
      }

      void targets
        .acquireDebugger(targetId)
        .then((debuggee) => {
          if (socket.destroyed) return;
          if (closed) {
            socket.destroy();
            return;
          }
          const accept = NodeCrypto.createHash("sha1")
            .update(`${wsKey.trim()}${WS_MAGIC_GUID}`)
            .digest("base64");
          socket.write(
            `HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ${accept}\r\n\r\n`,
          );
          sockets.add(socket);

          const unsubscribe = debuggee.subscribe({
            onMessage: (method, params, sessionId) => {
              const payload: Record<string, unknown> = { method, params };
              if (typeof sessionId === "string" && sessionId.length > 0) {
                payload["sessionId"] = sessionId;
              }
              sendWsText(socket, JSON.stringify(payload));
            },
            onDetach: () => {
              sendWsClose(socket, 1001);
            },
          });

          let cleaned = false;
          const cleanup = () => {
            if (cleaned) return;
            cleaned = true;
            sockets.delete(socket);
            unsubscribe();
          };

          socket.on("close", cleanup);
          socket.on("error", cleanup);

          let buffer: Buffer = head.length > 0 ? Buffer.from(head) : Buffer.alloc(0);
          let fragmentedOpcode: number | null = null;
          let fragmentedChunks: Array<Buffer> = [];
          let fragmentedLength = 0;

          const handleTextMessage = (raw: string) => {
            const command = parseCdpRequest(raw);
            if (!command) return;
            if (isBlockedCdpMethod(command.method)) {
              const response: Record<string, unknown> = {
                id: command.id,
                error: {
                  code: -32601,
                  message: `${command.method} is not available on this bridge`,
                },
              };
              if (command.sessionId !== undefined) response["sessionId"] = command.sessionId;
              sendWsText(socket, JSON.stringify(response));
              return;
            }
            void debuggee.sendCommand(command.method, command.params ?? {}, command.sessionId).then(
              (result) => {
                const response: Record<string, unknown> = {
                  id: command.id,
                  result: result ?? {},
                };
                if (command.sessionId !== undefined) response["sessionId"] = command.sessionId;
                sendWsText(socket, JSON.stringify(response));
              },
              (error: unknown) => {
                const response: Record<string, unknown> = {
                  id: command.id,
                  error: {
                    code: -32000,
                    message: error instanceof Error ? error.message : String(error),
                  },
                };
                if (command.sessionId !== undefined) response["sessionId"] = command.sessionId;
                sendWsText(socket, JSON.stringify(response));
              },
            );
          };

          const drainFrames = () => {
            while (buffer.length >= 2) {
              const firstByte = buffer[0]!;
              const secondByte = buffer[1]!;
              const fin = (firstByte & 0x80) !== 0;
              const opcode = firstByte & 0x0f;
              const masked = (secondByte & 0x80) !== 0;
              let payloadLength = secondByte & 0x7f;
              let offset = 2;

              if (payloadLength === 126) {
                if (buffer.length < 4) return;
                payloadLength = buffer.readUInt16BE(2);
                offset = 4;
              } else if (payloadLength === 127) {
                if (buffer.length < 10) return;
                const bigLength = buffer.readBigUInt64BE(2);
                if (bigLength > BigInt(MAX_WS_PAYLOAD_BYTES)) {
                  sendWsClose(socket, 1009);
                  return;
                }
                payloadLength = Number(bigLength);
                offset = 10;
              }

              if (payloadLength > MAX_WS_PAYLOAD_BYTES) {
                sendWsClose(socket, 1009);
                return;
              }

              const maskBytes = masked ? 4 : 0;
              if (buffer.length < offset + maskBytes + payloadLength) return;

              const payload = Buffer.allocUnsafe(payloadLength);
              if (masked) {
                const mask = buffer.subarray(offset, offset + 4);
                const dataStart = offset + 4;
                for (let index = 0; index < payloadLength; index += 1) {
                  payload[index] = buffer[dataStart + index]! ^ mask[index & 3]!;
                }
              } else {
                buffer.copy(payload, 0, offset, offset + payloadLength);
              }
              buffer = buffer.subarray(offset + maskBytes + payloadLength);

              if (opcode === 0x8) {
                cleanup();
                sendWsClose(socket, 1000);
                return;
              }
              if (opcode === 0x9) {
                if (!socket.destroyed && socket.writable) {
                  socket.write(encodeWsFrame(0xa, payload));
                }
                continue;
              }
              if (opcode === 0xa) {
                continue;
              }

              if (opcode === 0x0) {
                if (fragmentedOpcode === null) {
                  sendWsClose(socket, 1002);
                  return;
                }
                fragmentedLength += payload.length;
                if (fragmentedLength > MAX_WS_PAYLOAD_BYTES) {
                  sendWsClose(socket, 1009);
                  return;
                }
                fragmentedChunks.push(payload);
                if (fin) {
                  const full = Buffer.concat(fragmentedChunks);
                  const completeOpcode = fragmentedOpcode;
                  fragmentedOpcode = null;
                  fragmentedChunks = [];
                  fragmentedLength = 0;
                  if (completeOpcode === 0x1) handleTextMessage(full.toString("utf8"));
                }
                continue;
              }

              if (opcode === 0x1 || opcode === 0x2) {
                if (!fin) {
                  fragmentedOpcode = opcode;
                  fragmentedChunks = [payload];
                  fragmentedLength = payload.length;
                } else if (opcode === 0x1) {
                  handleTextMessage(payload.toString("utf8"));
                }
              }
            }
          };

          socket.on("data", (chunk: Buffer) => {
            buffer = buffer.length === 0 ? chunk : Buffer.concat([buffer, chunk]);
            drainFrames();
          });

          if (buffer.length > 0) drainFrames();
        })
        .catch((error: unknown) => {
          rejectUpgrade(
            socket,
            404,
            error instanceof Error ? error.message.replace(/[\r\n]+/g, " ") : "Target unavailable",
          );
        });
    });

    server.once("error", (error) => {
      reject(error);
    });

    server.listen(port, "127.0.0.1", () => {
      const address = server.address();
      if (typeof address !== "object" || address === null) {
        server.close();
        reject(new Error("Local CDP bridge did not bind to an IPv4 port."));
        return;
      }
      resolve({
        port: address.port,
        close: () =>
          new Promise<void>((resolveClose) => {
            closed = true;
            for (const socket of sockets) socket.destroy();
            sockets.clear();
            server.close(() => resolveClose());
          }),
      });
    });
  });

export class LocalCdpBridge extends Context.Service<
  LocalCdpBridge,
  {
    readonly start: Effect.Effect<DesktopPreviewCdpState>;
    readonly getState: Effect.Effect<DesktopPreviewCdpState>;
    readonly setConfig: (
      input: DesktopPreviewCdpConfigInput,
    ) => Effect.Effect<DesktopPreviewCdpState, DesktopAppSettings.DesktopSettingsWriteError>;
  }
>()("@t3tools/desktop/preview/LocalCdpBridge") {}

const wrapElectronDebugger = (debuggee: Electron.Debugger): CdpTargetDebugger => ({
  sendCommand: (method, commandParams, sessionId) =>
    debuggee.sendCommand(method, commandParams, sessionId),
  subscribe: ({ onMessage, onDetach }) => {
    const messageListener = (
      _event: Electron.Event,
      method: string,
      params: unknown,
      sessionId: string,
    ) => {
      onMessage(method, params, sessionId);
    };
    const detachListener = () => {
      onDetach();
    };
    debuggee.on("message", messageListener);
    debuggee.on("detach", detachListener);
    return () => {
      debuggee.off("message", messageListener);
      debuggee.off("detach", detachListener);
    };
  },
});

const make = Effect.gen(function* () {
  const environment = yield* DesktopEnvironment.DesktopEnvironment;
  const appSettings = yield* DesktopAppSettings.DesktopAppSettings;
  const previewManager = yield* PreviewManager.PreviewManager;
  const browserHost = yield* DesktopBrowserHost.DesktopBrowserHost;
  const runPromise = Effect.runPromiseWith(yield* Effect.context<never>());
  const mutex = yield* Semaphore.make(1);
  const runningRef = yield* Ref.make<RunningLocalCdpServer | null>(null);
  const stateRef = yield* Ref.make<DesktopPreviewCdpState>({
    enabled: false,
    configuredPort: DesktopAppSettings.DEFAULT_PREVIEW_CDP_PORT,
    listeningPort: null,
    error: null,
  });

  const stopRunning = Effect.gen(function* () {
    const running = yield* Ref.getAndSet(runningRef, null);
    if (running !== null) {
      yield* Effect.promise(() => running.close()).pipe(Effect.ignore);
    }
    browserHost.setCdpPort(null);
  });

  yield* Effect.addFinalizer(() => stopRunning);

  const reconcile = (enabled: boolean, configuredPort: number) =>
    mutex.withPermits(1)(
      Effect.gen(function* () {
        const current = yield* Ref.get(runningRef);
        if (!enabled) {
          yield* stopRunning;
          const next: DesktopPreviewCdpState = {
            enabled: false,
            configuredPort,
            listeningPort: null,
            error: null,
          };
          yield* Ref.set(stateRef, next);
          return next;
        }
        if (current !== null && current.port === configuredPort) {
          browserHost.setCdpPort(current.port);
          const next: DesktopPreviewCdpState = {
            enabled: true,
            configuredPort,
            listeningPort: current.port,
            error: null,
          };
          yield* Ref.set(stateRef, next);
          return next;
        }
        yield* stopRunning;
        const started = yield* Effect.tryPromise({
          try: () =>
            startLocalCdpHttpServer(configuredPort, {
              appVersion: environment.appVersion,
              listTargets: () => runPromise(previewManager.listCdpTargets),
              acquireDebugger: (targetId) =>
                runPromise(previewManager.acquireCdpDebugger(targetId)).then(wrapElectronDebugger),
            }),
          catch: (cause) =>
            cause instanceof Error ? cause.message : `Failed to bind 127.0.0.1:${configuredPort}`,
        }).pipe(Effect.result);

        if (started._tag === "Failure") {
          browserHost.setCdpPort(null);
          const next: DesktopPreviewCdpState = {
            enabled: true,
            configuredPort,
            listeningPort: null,
            error: started.failure,
          };
          yield* Ref.set(stateRef, next);
          return next;
        }

        yield* Ref.set(runningRef, started.success);
        browserHost.setCdpPort(started.success.port);
        const next: DesktopPreviewCdpState = {
          enabled: true,
          configuredPort,
          listeningPort: started.success.port,
          error: null,
        };
        yield* Ref.set(stateRef, next);
        return next;
      }),
    );

  return LocalCdpBridge.of({
    start: Effect.gen(function* () {
      const settings = yield* appSettings.get;
      return yield* reconcile(settings.previewCdpEnabled, settings.previewCdpPort);
    }).pipe(Effect.withSpan("LocalCdpBridge.start")),
    getState: Ref.get(stateRef),
    setConfig: Effect.fn("LocalCdpBridge.setConfig")(function* (input) {
      const portOption =
        input.port === undefined
          ? Option.none()
          : Option.some(DesktopAppSettings.normalizePreviewCdpPort(input.port));
      const { settings } = yield* appSettings.setPreviewCdp({
        enabled: input.enabled,
        port: portOption,
      });
      return yield* reconcile(settings.previewCdpEnabled, settings.previewCdpPort);
    }),
  });
});

export const layer = Layer.effect(LocalCdpBridge, make);

export const layerTest = Layer.succeed(
  LocalCdpBridge,
  LocalCdpBridge.of({
    start: Effect.succeed({
      enabled: false,
      configuredPort: DesktopAppSettings.DEFAULT_PREVIEW_CDP_PORT,
      listeningPort: null,
      error: null,
    }),
    getState: Effect.succeed({
      enabled: false,
      configuredPort: DesktopAppSettings.DEFAULT_PREVIEW_CDP_PORT,
      listeningPort: null,
      error: null,
    }),
    setConfig: Effect.fn("LocalCdpBridge.setConfig")(function ({ enabled, port }) {
      return Effect.succeed({
        enabled,
        configuredPort: port ?? DesktopAppSettings.DEFAULT_PREVIEW_CDP_PORT,
        listeningPort: null,
        error: null,
      });
    }),
  }),
);
