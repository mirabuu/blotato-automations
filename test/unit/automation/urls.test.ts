// Where a customer webhook may point: the address ranges refused at publish and at send.
import { describe, expect, it } from "vitest";
import { isPrivateAddress, webhookUrlProblem } from "../../../src/automation/urls.js";

describe("isPrivateAddress", () => {
  it.each([
    "0.0.0.0", "10.0.0.1", "100.64.0.1", "127.0.0.1", "169.254.169.254", "172.16.0.1", "172.31.255.255", "192.0.0.8",
    "192.168.1.1", "198.18.0.1", "224.0.0.1", "255.255.255.255",
    "::", "::1", "[::1]", "fc00::1", "fd12:3456::1", "fe80::1", "ff02::1", "::ffff:10.0.0.1", "::ffff:169.254.169.254",
  ])("%s is private", (address) => {
    expect(isPrivateAddress(address)).toBe(true);
  });

  it.each(["93.184.216.34", "172.32.0.1", "100.128.0.1", "8.8.8.8", "2606:4700::1111", "::ffff:8.8.8.8", "example.com"])("%s is not", (address) => {
    expect(isPrivateAddress(address)).toBe(false);
  });
});

describe("webhookUrlProblem", () => {
  it.each([
    ["https://hooks.example.com/lead", undefined],
    ["http://hooks.example.com/lead", "webhooks must use https"],
    ["https://api.local/x", expect.stringContaining("private")],
    ["https://[fe80::1]/x", expect.stringContaining("private")],
    ["nope", "not a URL"],
  ])("%s → %s", (url, problem) => {
    expect(webhookUrlProblem(url)).toEqual(problem);
  });
});

describe("addresses written in other forms", () => {
  it.each([
    "::ffff:a9fe:a9fe", "[::ffff:a9fe:a9fe]", "::ffff:7f00:1", "::ffff:a00:1", // IPv4-mapped, hex: metadata, loopback, 10/8
    "::7f00:1",          // IPv4-compatible loopback
    "64:ff9b::a9fe:a9fe", // NAT64 of the metadata address
    "2002:a9fe:a9fe::1", // 6to4 of the metadata address
    "fec0::1", "2001:db8::1", "192.0.2.1", "198.51.100.7", "203.0.113.9",
  ])("%s is private", (address) => {
    expect(isPrivateAddress(address)).toBe(true);
  });

  it.each([
    ["https://[::ffff:169.254.169.254]/latest/meta-data/", /private/],
    ["https://[::ffff:127.0.0.1]/h", /private/],
    ["https://[::ffff:10.0.0.1]/h", /private/],
    ["https://localhost./h", /private/],
    ["https://metadata.google.internal./computeMetadata/v1/", /private/],
    ["https://user:secret@hooks.example.com/h", /credentials/],
  ])("refuses %s", (url, problem) => {
    expect(webhookUrlProblem(url)).toMatch(problem);
  });
});
