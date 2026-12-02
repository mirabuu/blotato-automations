import { BlockList, isIP } from "node:net";

/**
 * Where a customer webhook may point (deny private, link-local and metadata ranges at publish and at
 * send). Pure: the publish check looks at the URL as written; the send check (adapters/webhook.ts) applies
 * `isPrivateAddress` again to every address the host name resolves to.
 */

/**
 * Loopback, private, carrier-grade NAT, link-local (cloud metadata), documentation, benchmark, multicast and
 * reserved ranges, IPv4 and IPv6. Node's BlockList matches an IPv4-mapped IPv6 address (`::ffff:a9fe:a9fe`, in any
 * spelling) against the IPv4 rules.
 */
const PRIVATE_RANGES = (() => {
  const list = new BlockList();
  const v4: ReadonlyArray<readonly [string, number]> = [
    ["0.0.0.0", 8], ["10.0.0.0", 8], ["100.64.0.0", 10], ["127.0.0.0", 8], ["169.254.0.0", 16], ["172.16.0.0", 12],
    ["192.0.0.0", 24], ["192.0.2.0", 24], ["192.168.0.0", 16], ["198.18.0.0", 15], ["198.51.100.0", 24],
    ["203.0.113.0", 24], ["224.0.0.0", 3], // 224/3: multicast, reserved, broadcast
  ];
  for (const [base, bits] of v4) list.addSubnet(base, bits, "ipv4");
  const v6: ReadonlyArray<readonly [string, number]> = [
    ["::", 96],          // unspecified, loopback and the deprecated IPv4-compatible form (::127.0.0.1)
    ["64:ff9b::", 96],   // NAT64: embeds an IPv4 address
    ["2001:db8::", 32],  // documentation
    ["2002::", 16],      // 6to4: embeds an IPv4 address
    ["fc00::", 7],       // unique local
    ["fe80::", 10],      // link-local
    ["fec0::", 10],      // site-local (deprecated)
    ["ff00::", 8],       // multicast
  ];
  for (const [base, bits] of v6) list.addSubnet(base, bits, "ipv6");
  return list;
})();

/** Is this IP address (IPv4 or IPv6, brackets allowed) in a private, link-local, metadata or reserved range? */
export const isPrivateAddress = (address: string): boolean => {
  const ip = address.replace(/^\[|\]$/g, "").toLowerCase();
  const family = isIP(ip);
  if (family === 4) return PRIVATE_RANGES.check(ip, "ipv4");
  if (family === 6) return PRIVATE_RANGES.check(ip, "ipv6");
  return false;
};

const PRIVATE_HOST_NAMES = /(^|\.)(localhost|internal|local)$/;

/** Why a webhook URL is refused at publish, or undefined when it may be published. */
export const webhookUrlProblem = (url: string): string | undefined => {
  let parsed: URL;
  try { parsed = new URL(url); } catch { return "not a URL"; }
  if (parsed.protocol !== "https:") return "webhooks must use https";
  if (parsed.username || parsed.password) return "webhook URLs must not carry credentials";
  const host = parsed.hostname.replace(/^\[|\]$/g, "").toLowerCase().replace(/\.$/, ""); // `localhost.` is localhost
  if (isPrivateAddress(host) || PRIVATE_HOST_NAMES.test(host)) return `webhook host ${host} is private, link-local or a metadata address`;
  return undefined;
};
