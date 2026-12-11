/**
 * Alpha: iOS Simulators on a Linux machine. x86sim runs Apple's simulator runtimes there and
 * crabapple serves them in serve-sim's stream and input formats, so the Device panel reads them
 * like a Mac's. Agents reach them through agent-device's `crabapple` provider plugin, which leases
 * a device to one session the way a Simlock lease does.
 */
import {
  DeviceBootError,
  type DeviceHostId,
  DeviceHostUnavailableError,
  DeviceOperationError,
} from "@t3tools/contracts";
import { waitForHttpReady } from "@t3tools/shared/httpReadiness";
import * as NetService from "@t3tools/shared/Net";
import { truncate } from "@t3tools/shared/String";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Context from "effect/Context";
import * as Duration from "effect/Duration";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";
import * as Scope from "effect/Scope";
import * as Stream from "effect/Stream";
import { HttpClient, HttpClientRequest } from "effect/http";
import * as ChildProcess from "effect/process/ChildProcess";
import * as ChildProcessSpawner from "effect/process/ChildProcessSpawner";

import * as ProcessRunner from "../processRunner.ts";
import { writeAgentDeviceConfig } from "./AgentDeviceTarget.ts";
import * as DeviceHost from "./DeviceHost.ts";

export const CRABAPPLE_COMMAND = "crabapple";
/** The provider id of crabapple's agent-device plugin. */
const AGENT_PROVIDER = "crabapple";
const READY_TIMEOUT_MS = 15_000;
const REQUEST_TIMEOUT = Duration.seconds(30);
// A first boot after a runtime install translates the whole system and takes minutes.
const BOOT_TIMEOUT = Duration.minutes(8);
const SHUTDOWN_TIMEOUT = Duration.minutes(2);
const CONNECT_TIMEOUT = Duration.seconds(30);
const STREAM_PATH = /^\/vendor\/serve-sim\/helper\/([^/]+)\/stream\.avcc$/;
const INPUT_PATH = "/vendor/serve-sim/helper/ws";
const SERVE_SIM_PREFIX = "/vendor/serve-sim/";

const decodeDevices = Schema.decodeUnknownEffect(
  Schema.Struct({
    devices: Schema.Array(
      Schema.Struct({
        id: Schema.String,
        name: Schema.String,
        model: Schema.String,
        os: Schema.String,
        booted: Schema.Boolean,
      }),
    ),
  }),
);
const decodeFailure = Schema.decodeUnknownOption(
  Schema.fromJsonString(Schema.Struct({ error: Schema.String })),
);

/** crabapple refused a request; `reason` is its own account of why. */
class SimulatorRequestError extends Schema.TaggedError<SimulatorRequestError>()(
  "SimulatorRequestError",
  { status: Schema.Int, reason: Schema.String },
) {
  override get message(): string {
    return this.reason;
  }
}

export interface SimulatorServer {
  readonly origin: string;
  readonly token: string;
  readonly child: ChildProcessSpawner.ChildProcessHandle;
  readonly scope: Scope.Closeable;
}

/** Starts `crabapple serve` on a loopback port of its own and waits until it answers. */
export const spawnServer = Effect.fn("LinuxSimulators.spawnServer")(function* (options: {
  readonly hostId: DeviceHostId;
  readonly env: NodeJS.ProcessEnv;
  readonly cwd: string;
}) {
  const spawner = yield* ChildProcessSpawner.ChildProcessSpawner;
  const net = yield* NetService.NetService;
  const random = yield* SecureRandom.SecureRandom;
  const fail = (step: string) => (cause: unknown) =>
    new DeviceHost.DeviceHostError({ hostId: options.hostId, step, cause });
  const port = yield* net
    .reserveLoopbackPort("127.0.0.1")
    .pipe(Effect.mapError(fail("reserving a port for crabapple")));
  const token = Buffer.from(
    yield* random.randomBytes(24).pipe(Effect.mapError(fail("making a token for crabapple"))),
  ).toString("hex");
  const origin = `http://127.0.0.1:${port}`;
  const scope = yield* Scope.make("sequential");
  return yield* Effect.gen(function* () {
    const child = yield* spawner
      .spawn(
        ChildProcess.make(CRABAPPLE_COMMAND, ["serve", "--listen", `127.0.0.1:${port}`], {
          cwd: options.cwd,
          detached: false,
          shell: false,
          stdout: "pipe",
          stderr: "pipe",
          // The token goes by environment so it never shows in a process listing.
          env: { ...options.env, CRABAPPLE_TOKEN: token },
        }),
      )
      .pipe(Effect.provideService(Scope.Scope, scope), Effect.mapError(fail("starting crabapple")));
    yield* Effect.forkIn(
      child.all.pipe(
        Stream.decodeText(),
        Stream.splitLines,
        Stream.runForEach((line) =>
          Effect.logDebug("crabapple output", { pid: Number(child.pid), output: line }),
        ),
        Effect.ignoreCause,
      ),
      scope,
    );
    yield* waitForHttpReady({
      baseUrl: origin,
      path: "/health",
      timeoutMs: READY_TIMEOUT_MS,
      makeError: (info) => fail("waiting for crabapple to answer")(info.cause),
    });
    yield* Effect.logInfo("crabapple started", { pid: Number(child.pid), port });
    return { origin, token, child, scope } satisfies SimulatorServer;
  }).pipe(Effect.onError(() => Scope.close(scope, Exit.void).pipe(Effect.ignore)));
});

export const stopServer = (server: SimulatorServer | null | undefined) =>
  server ? Scope.close(server.scope, Exit.void).pipe(Effect.ignore) : Effect.void;

/** The shared agent-device daemon and CLI a device's session is connected through. */
export interface SimulatorAgent {
  readonly endpoint: DeviceHost.AgentDeviceEndpoint;
  readonly nodePath: string;
  readonly env: NodeJS.ProcessEnv;
  /** Holds one folder per device with that device's connection. */
  readonly stateDir: string;
}

export interface LinuxSimulators {
  readonly devices: DeviceHost.DeviceOperations;
  readonly owns: (deviceId: string) => boolean;
  readonly upstream: NonNullable<DeviceHost.DeviceHostReady["overrideUpstream"]>;
}

/**
 * Device operations over a running crabapple. `connections` outlives one `make`, so a device
 * stays connected to its agent session across the host rebuilding its operations.
 */
export const make = (options: {
  readonly hostId: DeviceHostId;
  readonly hostLabel: string;
  readonly server: SimulatorServer;
  readonly http: HttpClient.HttpClient;
  readonly agent: SimulatorAgent | null;
  readonly known: Set<string>;
  readonly connections: Map<string, { readonly daemon: string; readonly session: string }>;
  readonly services: Context.Context<
    FileSystem.FileSystem | Path.Path | ProcessRunner.ProcessRunner
  >;
}): LinuxSimulators => {
  const { hostId, server, known, connections } = options;
  const http = options.http.pipe(
    HttpClient.mapRequest(HttpClientRequest.bearerToken(server.token)),
    HttpClient.withScope,
  );
  const operationError = (operation: string) => (cause: unknown) =>
    new DeviceOperationError({ operation, reason: "request_failed", cause });
  const unavailable = (reason: string, cause?: unknown) =>
    new DeviceHostUnavailableError({
      hostId,
      hostLabel: options.hostLabel,
      reason,
      ...(cause === undefined ? {} : { cause }),
    });

  /**
   * crabapple answers a failed request with `{error}`, which is the text worth showing. The
   * caller reads the body, so the caller closes the scope.
   */
  const send = Effect.fn("LinuxSimulators.send")(function* (
    request: HttpClientRequest.HttpClientRequest,
    timeout: Duration.Input,
  ) {
    const response = yield* http.execute(request).pipe(Effect.timeout(timeout));
    if (response.status >= 200 && response.status < 300) return response;
    const body = yield* response.text.pipe(Effect.orElseSucceed(() => ""));
    const failure = decodeFailure(body);
    return yield* new SimulatorRequestError({
      status: response.status,
      reason:
        failure._tag === "Some"
          ? failure.value.error
          : `crabapple answered HTTP ${response.status}.`,
    });
  });

  const devicePath = (id: string, action: string) =>
    `${server.origin}/v1/devices/${encodeURIComponent(id)}/${action}`;

  const list = send(HttpClientRequest.get(`${server.origin}/v1/devices`), REQUEST_TIMEOUT).pipe(
    Effect.flatMap((response) => response.json),
    Effect.flatMap(decodeDevices),
    Effect.map(({ devices }) => {
      known.clear();
      for (const device of devices) known.add(device.id);
      // The Device panel picks its frame by model name; a second device of one model adds its own.
      const perModel = new Map<string, number>();
      for (const device of devices)
        perModel.set(device.model, (perModel.get(device.model) ?? 0) + 1);
      return devices.map((device): DeviceHost.HostDevice => ({
        id: device.id,
        platform: "ios",
        name: perModel.get(device.model) === 1 ? device.model : `${device.model} (${device.name})`,
        version: device.os,
        booted: device.booted,
        physical: false,
      }));
    }),
    Effect.scoped,
    Effect.mapError(operationError("list")),
  );

  const boot = (device: DeviceHost.HostDevice) =>
    send(HttpClientRequest.post(devicePath(device.id, "boot")), BOOT_TIMEOUT).pipe(
      Effect.as(device.id),
      Effect.scoped,
      Effect.mapError((cause) => {
        const reason =
          cause._tag === "SimulatorRequestError"
            ? cause.reason
            : "crabapple did not answer in time.";
        return new DeviceBootError({
          hostId,
          deviceId: device.id,
          reason: "launch_failed",
          diagnostics: truncate(reason, 1_997),
          cause,
        });
      }),
    );

  const agentDevice = Effect.fn("LinuxSimulators.agentDevice")(function* (
    agent: SimulatorAgent,
    configPath: string,
    session: string,
    args: ReadonlyArray<string>,
  ) {
    const runner = yield* ProcessRunner.ProcessRunner;
    const result = yield* runner
      .run({
        command: agent.nodePath,
        args: [
          agent.endpoint.entryPath,
          ...args,
          "--session",
          session,
          "--config",
          configPath,
          "--json",
        ],
        env: { ...agent.env, AGENT_DEVICE_NO_UPDATE_NOTIFIER: "1", NO_COLOR: "1" },
        timeout: CONNECT_TIMEOUT,
      })
      .pipe(Effect.mapError((cause) => unavailable("agent-device could not run.", cause)));
    if (result.code !== 0)
      return yield* unavailable(
        `agent-device could not connect to this simulator. Install crabapple's agent-device plugin, then retry. ${truncate(result.stdout.trim() || result.stderr.trim(), 600)}`,
      );
  });

  /**
   * One session per device, shared by every thread, connected through the provider plugin once.
   * The agent's own CLI then needs only the session and the folder holding its connection.
   */
  const agentEndpoint = Effect.fn("LinuxSimulators.agentEndpoint")(function* (deviceId: string) {
    const agent = options.agent;
    if (!agent) return yield* unavailable("Agent tools are not running.");
    const path = yield* Path.Path;
    const session = `t3-${deviceId}`;
    const stateDir = path.join(agent.stateDir, deviceId);
    const binding: DeviceHost.AgentDeviceBinding = {
      baseUrl: agent.endpoint.baseUrl,
      token: agent.endpoint.token,
      agentDeviceId: null,
      session,
      stateDir,
    };
    const daemon = `${agent.endpoint.baseUrl} ${agent.endpoint.token}`;
    if (connections.get(deviceId)?.daemon === daemon) return binding;
    const configPath = path.join(stateDir, "agent-device.json");
    yield* writeAgentDeviceConfig(configPath, { ...binding, stateDir }).pipe(
      Effect.mapError((cause) => unavailable("Could not write the agent-device config.", cause)),
    );
    yield* agentDevice(agent, configPath, session, [
      "connect",
      AGENT_PROVIDER,
      "--device",
      deviceId,
      "--force",
    ]);
    connections.set(deviceId, { daemon, session });
    return binding;
  }, Effect.provide(options.services));

  const devices: DeviceHost.DeviceOperations = {
    list: list.pipe(Effect.map((listed) => ({ devices: listed, detail: undefined }))),
    boot,
    // crabapple's boot returns at once for a running device and starts x86sim's video hub.
    attach: (device) => boot(device).pipe(Effect.asVoid, Effect.mapError(operationError("attach"))),
    shutdown: (device) =>
      send(HttpClientRequest.post(devicePath(device.id, "shutdown")), SHUTDOWN_TIMEOUT).pipe(
        Effect.tap(() => Effect.sync(() => connections.delete(device.id))),
        Effect.asVoid,
        Effect.scoped,
        Effect.mapError(operationError("shutdown")),
      ),
    screenshot: (device) =>
      send(HttpClientRequest.get(devicePath(device.id, "screenshot.png")), REQUEST_TIMEOUT).pipe(
        Effect.flatMap((response) => response.arrayBuffer),
        Effect.map((buffer) => new Uint8Array(buffer)),
        Effect.scoped,
        Effect.mapError(operationError("screenshot")),
      ),
    agentEndpoint,
  };

  const upstream: LinuxSimulators["upstream"] = (hubPath, search) =>
    Effect.sync(() => {
      if (!hubPath.startsWith(SERVE_SIM_PREFIX)) return undefined;
      // crabapple serves serve-sim's stream and input; its other routes have no answer here.
      if (!STREAM_PATH.test(hubPath) && hubPath !== INPUT_PATH) return null;
      const query = search.size > 0 ? `?${search.toString()}` : "";
      return {
        url: `${server.origin}${hubPath}${query}`,
        headers: { authorization: `Bearer ${server.token}` },
        protocols: [],
      };
    });

  return { devices, owns: (deviceId) => known.has(deviceId), upstream };
};

/** One host's Android devices from its hub and its iOS Simulators from crabapple. */
export const mergeOperations = (
  hub: DeviceHost.DeviceOperations,
  simulators: LinuxSimulators,
): DeviceHost.DeviceOperations => ({
  list: Effect.all([hub.list, simulators.devices.list.pipe(Effect.result)]).pipe(
    Effect.map(([listed, ios]) =>
      ios._tag === "Success"
        ? { ...listed, devices: [...listed.devices, ...ios.success.devices] }
        : {
            ...listed,
            incompletePlatforms: [...(listed.incompletePlatforms ?? []), "ios" as const],
          },
    ),
  ),
  boot: (device, context) =>
    device.platform === "ios"
      ? simulators.devices.boot(device, context)
      : hub.boot(device, context),
  attach: (device) =>
    device.platform === "ios" ? simulators.devices.attach(device) : hub.attach(device),
  shutdown: (device) =>
    device.platform === "ios" ? simulators.devices.shutdown(device) : hub.shutdown(device),
  screenshot: (device) =>
    device.platform === "ios" ? simulators.devices.screenshot(device) : hub.screenshot(device),
  agentEndpoint: (deviceId) =>
    simulators.owns(deviceId) && simulators.devices.agentEndpoint
      ? simulators.devices.agentEndpoint(deviceId)
      : Effect.succeed(null),
});
