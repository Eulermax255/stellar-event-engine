import net from "node:net";
import tls from "node:tls";
import type { RedisClientLike } from "./redis";

function encodeRespCommand(args: string[]): string {
  const lines = [`*${args.length}`];
  for (const arg of args) {
    lines.push(`$${Buffer.byteLength(arg, "utf8")}`, arg);
  }
  return `${lines.join("\r\n")}\r\n`;
}

/**
 * Minimal zero-dependency RESP2 Redis client supporting PUBLISH and XADD.
 * Works with `redis://` and `rediss://` URLs with optional password auth.
 */
export class RespRedisClient implements RedisClientLike {
  private readonly url: URL;

  constructor(redisUrl: string) {
    this.url = new URL(redisUrl);
  }

  async publish(channel: string, message: string): Promise<number> {
    const reply = await this.send(["PUBLISH", channel, message]);
    return Number(reply.replace(/^:/, ""));
  }

  async xadd(stream: string, id: string, ...args: string[]): Promise<string | null> {
    const reply = await this.send(["XADD", stream, id, ...args]);
    if (reply.startsWith("$-1")) return null;
    const lines = reply.split("\r\n");
    return lines[1] ?? lines[0] ?? null;
  }

  private async send(command: string[]): Promise<string> {
    const isTls = this.url.protocol === "rediss:";
    const port = this.url.port ? Number(this.url.port) : 6379;
    const host = this.url.hostname;
    const password = this.url.password ? decodeURIComponent(this.url.password) : "";
    const username = this.url.username ? decodeURIComponent(this.url.username) : "";

    const socket = await new Promise<net.Socket | tls.TLSSocket>((resolve, reject) => {
      const s = isTls ? tls.connect({ host, port }) : net.connect({ host, port });
      s.setTimeout(5_000);
      s.once("error", reject);
      s.once("timeout", () => reject(new Error("Redis connection timed out")));
      s.once(isTls ? "secureConnect" : "connect", () => resolve(s));
    });

    try {
      if (password) {
        const authArgs = username ? ["AUTH", username, password] : ["AUTH", password];
        await this.exec(socket, authArgs);
      }
      return await this.exec(socket, command);
    } finally {
      socket.destroy();
    }
  }

  private exec(socket: net.Socket | tls.TLSSocket, args: string[]): Promise<string> {
    return new Promise((resolve, reject) => {
      let buf = "";
      const onData = (chunk: Buffer) => {
        buf += chunk.toString("utf8");
        if (buf.endsWith("\r\n")) {
          socket.removeListener("data", onData);
          if (buf.startsWith("-")) {
            reject(new Error(`Redis error: ${buf.slice(1).trim()}`));
            return;
          }
          resolve(buf.trimEnd());
        }
      };
      socket.on("data", onData);
      socket.once("error", reject);
      socket.write(encodeRespCommand(args));
    });
  }
}
