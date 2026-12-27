import crypto from "node:crypto";

const PREFIX = "enc:v1:";

function deriveKey(secret: string): Buffer {
  return crypto.createHash("sha256").update(secret).digest();
}

export function encryptValue(plaintext: string, encryptionKey: string): string {
  const key = deriveKey(encryptionKey);
  const iv = crypto.randomBytes(12);
  const cipher = crypto.createCipheriv("aes-256-gcm", key, iv);
  const encrypted = Buffer.concat([cipher.update(plaintext, "utf8"), cipher.final()]);
  const tag = cipher.getAuthTag();
  return `${PREFIX}${iv.toString("base64")}:${tag.toString("base64")}:${encrypted.toString("base64")}`;
}

export function decryptValue(value: string, encryptionKey: string): string {
  if (!value.startsWith(PREFIX)) {
    return value;
  }
  const parts = value.slice(PREFIX.length).split(":");
  if (parts.length !== 3) {
    throw new Error("Malformed encrypted secret value");
  }
  const [ivB64 = "", tagB64 = "", dataB64 = ""] = parts;
  const key = deriveKey(encryptionKey);
  const decipher = crypto.createDecipheriv("aes-256-gcm", key, Buffer.from(ivB64, "base64"));
  decipher.setAuthTag(Buffer.from(tagB64, "base64"));
  const decrypted = Buffer.concat([
    decipher.update(Buffer.from(dataB64, "base64")),
    decipher.final(),
  ]);
  return decrypted.toString("utf8");
}

const SENSITIVE_KEYS = ["secret", "password", "token"] as const;

export function encryptSinkConfig(
  config: Record<string, unknown>,
  encryptionKey: string,
): Record<string, unknown> {
  if (!encryptionKey) return config;
  const out: Record<string, unknown> = { ...config };
  for (const key of SENSITIVE_KEYS) {
    const val = out[key];
    if (typeof val === "string" && val.length > 0 && !val.startsWith(PREFIX)) {
      out[key] = encryptValue(val, encryptionKey);
    }
  }
  return out;
}

export function decryptSinkConfig(
  config: Record<string, unknown>,
  encryptionKey: string,
): Record<string, unknown> {
  if (!encryptionKey) return config;
  const out: Record<string, unknown> = { ...config };
  for (const key of SENSITIVE_KEYS) {
    const val = out[key];
    if (typeof val === "string" && val.startsWith(PREFIX)) {
      out[key] = decryptValue(val, encryptionKey);
    }
  }
  return out;
}
