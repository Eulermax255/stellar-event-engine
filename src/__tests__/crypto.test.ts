import {
  decryptSinkConfig,
  decryptValue,
  encryptSinkConfig,
  encryptValue,
} from "../security/crypto";

describe("AES-256-GCM secret encryption", () => {
  it("encrypts and decrypts individual secrets and sinkConfig fields", () => {
    const key = "my-master-encryption-key";
    const cipher = encryptValue("whsec_super_secret", key);
    expect(cipher.startsWith("enc:v1:")).toBe(true);
    expect(cipher).not.toContain("whsec_super_secret");
    expect(decryptValue(cipher, key)).toBe("whsec_super_secret");

    const encryptedConfig = encryptSinkConfig(
      { url: "https://example.com/hook", secret: "s1", token: "t1" },
      key,
    );
    expect(encryptedConfig.url).toBe("https://example.com/hook");
    expect(String(encryptedConfig.secret).startsWith("enc:v1:")).toBe(true);
    expect(String(encryptedConfig.token).startsWith("enc:v1:")).toBe(true);

    const decryptedConfig = decryptSinkConfig(encryptedConfig, key);
    expect(decryptedConfig).toEqual({
      url: "https://example.com/hook",
      secret: "s1",
      token: "t1",
    });
  });

  it("leaves config untouched when encryption key is empty", () => {
    const cfg = { url: "https://example.com", secret: "plain" };
    expect(encryptSinkConfig(cfg, "")).toEqual(cfg);
    expect(decryptSinkConfig(cfg, "")).toEqual(cfg);
  });
});
