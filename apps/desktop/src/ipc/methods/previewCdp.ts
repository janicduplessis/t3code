import {
  DesktopPreviewCdpConfigInputSchema,
  DesktopPreviewCdpStateSchema,
} from "@t3tools/contracts";
import * as Effect from "effect/Effect";
import * as Schema from "effect/Schema";

import * as LocalCdpBridge from "../../preview/LocalCdpBridge.ts";
import * as IpcChannels from "../channels.ts";
import * as DesktopIpc from "../DesktopIpc.ts";

export const getPreviewCdpState = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.GET_PREVIEW_CDP_STATE_CHANNEL,
  payload: Schema.Void,
  result: DesktopPreviewCdpStateSchema,
  handler: Effect.fn("desktop.ipc.previewCdp.getState")(function* () {
    const bridge = yield* LocalCdpBridge.LocalCdpBridge;
    return yield* bridge.getState;
  }),
});

export const setPreviewCdpConfig = DesktopIpc.makeIpcMethod({
  channel: IpcChannels.SET_PREVIEW_CDP_CONFIG_CHANNEL,
  payload: DesktopPreviewCdpConfigInputSchema,
  result: DesktopPreviewCdpStateSchema,
  handler: Effect.fn("desktop.ipc.previewCdp.setConfig")(function* (input) {
    const bridge = yield* LocalCdpBridge.LocalCdpBridge;
    return yield* bridge.setConfig(input);
  }),
});
