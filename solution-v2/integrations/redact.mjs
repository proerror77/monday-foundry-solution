// Single authoritative redaction & secret-assertion module shared across all V2 collectors,
// discovery pipelines, sandbox compute adapters, and Postgres inventory SQL writers.

export const FORBIDDEN_FIELD_RE = /^(api[_-]?key|api[_-]?secret|access[_-]?key[_-]?(?:id|secret)?|security[_-]?token|secret|password|passwd|token|access[_-]?token|refresh[_-]?token|private[_-]?key|passphrase|ssh[_-]?key|credentials?|auth[_-]?header|cookie|session[_-]?secret)$/i;

const PRIVATE_IPV4_BODY = '(?:10(?:\\.(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)){3}|172\\.(?:1[6-9]|2\\d|3[01])(?:\\.(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)){2}|192\\.168(?:\\.(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)){2}|127(?:\\.(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)){3}|169\\.254(?:\\.(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)){2})';
const PRIVATE_IPV4_RE = new RegExp(`(?<![0-9.])${PRIVATE_IPV4_BODY}(?![0-9.])`, 'g');
const PRIVATE_IPV4_ASSERT_RE = new RegExp(`(?<![0-9.])${PRIVATE_IPV4_BODY}(?![0-9.])`);
const ANY_IPV4_BODY = '(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)(?:\\.(?:25[0-5]|2[0-4]\\d|1?\\d?\\d)){3}';
const ANY_IPV4_RE = new RegExp(`(?<![0-9.])${ANY_IPV4_BODY}(?![0-9.])`, 'g');
const ANY_IPV4_ASSERT_RE = new RegExp(`(?<![0-9.])${ANY_IPV4_BODY}(?![0-9.])`);
// Matches full 8-group IPv6 and compressed (`::`) IPv6 (including IPv4-mapped `::ffff:a.b.c.d`) without
// falsely matching ISO timestamps (`00:00:00`) or `provider:account:scope:native` external keys.
const ANY_IPV6_BODY = `(?:(?:[0-9A-Fa-f]{1,4}:){7}[0-9A-Fa-f]{1,4}|(?:[0-9A-Fa-f]{1,4}:){1,7}:(?:[0-9A-Fa-f]{1,4}(?::[0-9A-Fa-f]{1,4}){0,5})?|::(?:ffff:(?:${ANY_IPV4_BODY}|[0-9A-Fa-f]{1,4}:[0-9A-Fa-f]{1,4})|[0-9A-Fa-f]{1,4}(?::[0-9A-Fa-f]{1,4}){0,6}))`;
const ANY_IPV6_RE = new RegExp(`(?<![0-9A-Fa-f:])${ANY_IPV6_BODY}(?![0-9A-Fa-f:])`, 'gi');
const ANY_IPV6_ASSERT_RE = new RegExp(`(?<![0-9A-Fa-f:])${ANY_IPV6_BODY}(?![0-9A-Fa-f:])`, 'i');

// Ordered carefully so broader/composite patterns (full PEM blocks, SSH keys including sk-ssh-*,
// credentialed URIs) are redacted before narrower tokens or email addresses.
const SECRET_VALUE_PATTERNS = [
  // Full PEM private key blocks (RSA, EC, PKCS8, OPENSSH, DSA, encrypted, generic).
  /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----[\s\S]*?-----END [A-Z0-9 ]*PRIVATE KEY-----/g,
  // Truncated PEM private key headers (and inline, RFC 1421 headers + optional blank line, or multi-line base64 body).
  /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----(?:[ \t]*[A-Za-z0-9+/=]{16,}|(?:[ \t]*\r?\n(?:Proc-Type|DEK-Info):[^\r\n]*)*(?:(?:[ \t]*\r?\n)?(?:[ \t]*\r?\n(?:[A-Za-z0-9+/=]{16,}|[A-Za-z0-9+/]{2,}={1,2}))+)?)/g,
  // SSH public keys including security-key sk-ssh-* formats (before sk- and email patterns).
  /\b(?:ssh-(?:rsa|ed25519|dss)|ecdsa-sha2-nistp(?:256|384|521)|sk-ssh-[a-z0-9-]+(?:@openssh\.com)?|sk-ecdsa-sha2-nistp(?:256|384|521)(?:@openssh\.com)?)\s+[A-Za-z0-9+/=]{16,}/g,
  // Bearer tokens (no trailing \b so base64 '=' padding is fully consumed).
  /\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/gi,
  // Generic credentialed URIs / DSNs (postgres://, rediss://, amqps://, clickhouse://, ftp://, https://, etc.).
  /\b[a-z][a-z0-9+.-]*:\/\/[^/\s:@]*:[^/\s@]+@/gi,
  // Provider API keys and tokens (sk- requires hyphen so skewness_2h and sklearn-1.5 are never touched).
  /\bsk-[A-Za-z0-9_-]{12,}/g,
  /\bgithub_pat_[A-Za-z0-9_]{20,}/g,
  /\bgh[pousr]_[A-Za-z0-9]{12,}/g,
  /\bglpat-[A-Za-z0-9_-]{12,}/g,
  /\bya29\.[A-Za-z0-9._-]+/g,
  /\bAIza[0-9A-Za-z_-]{20,}/g,
  /\bAKIA[0-9A-Z]{16}\b/g,
  /\bLTAI[0-9A-Za-z]{12,24}\b/g,
  /\bxox[baprs]-[A-Za-z0-9-]+/g,
  // RFC1918, loopback, and link-local IPv4 addresses.
  PRIVATE_IPV4_RE,
  // Email addresses.
  /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/g,
];

const FORBIDDEN_SERIALIZED_CHECKS = [
  { name: 'private key block', re: /-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----/ },
  { name: 'SSH key', re: /\b(?:ssh-(?:rsa|ed25519|dss)|ecdsa-sha2-nistp(?:256|384|521)|sk-ssh-[a-z0-9-]+(?:@openssh\.com)?|sk-ecdsa-sha2-nistp(?:256|384|521)(?:@openssh\.com)?)\s+[A-Za-z0-9+/=]{16,}/ },
  { name: 'bearer token', re: /\bBearer\s+[A-Za-z0-9._~+/=-]{8,}/i },
  { name: 'credentialed URI', re: /\b[a-z][a-z0-9+.-]*:\/\/[^/\s:@]*:[^/\s@]+@/i },
  { name: 'API key', re: /\bsk-[A-Za-z0-9_-]{12,}/ },
  { name: 'GitHub PAT', re: /\bgithub_pat_[A-Za-z0-9_]{20,}/ },
  { name: 'GitHub token', re: /\bgh[pousr]_[A-Za-z0-9]{12,}/ },
  { name: 'GitLab token', re: /\bglpat-[A-Za-z0-9_-]{12,}/ },
  { name: 'Google OAuth token', re: /\bya29\.[A-Za-z0-9._-]+/ },
  { name: 'Google API key', re: /\bAIza[0-9A-Za-z_-]{20,}/ },
  { name: 'AWS access key', re: /\bAKIA[0-9A-Z]{16}\b/ },
  { name: 'Aliyun AccessKeyId', re: /\bLTAI[0-9A-Za-z]{12,24}\b/ },
  { name: 'Slack token', re: /\bxox[baprs]-[A-Za-z0-9-]+/ },
  { name: 'private IPv4 address', re: PRIVATE_IPV4_ASSERT_RE },
  { name: 'email address', re: /\b[A-Za-z0-9._%+-]+@[A-Za-z0-9.-]+\.[A-Za-z]{2,}\b/ },
];

/** Redacts credentials, tokens, private keys, SSH keys, private IPs, emails, and embedded URI passwords from text. */
export function redactText(text) {
  let out = String(text ?? '');
  for (const re of SECRET_VALUE_PATTERNS) {
    out = out.replace(re, '[REDACTED]');
  }
  return out;
}

/** Recursively strips forbidden secret/credential keys and redacts string values without mutating input. */
export function sanitizeValue(value) {
  if (typeof value === 'string') return redactText(value);
  if (Array.isArray(value)) return value.map(item => sanitizeValue(item));
  if (value && typeof value === 'object') {
    const out = {};
    for (const [k, v] of Object.entries(value)) {
      if (FORBIDDEN_FIELD_RE.test(k)) continue;
      if (v === undefined || v === null || v === '') continue;
      const cleaned = sanitizeValue(v);
      if (Array.isArray(cleaned) && cleaned.length === 0 && k !== 'markings') continue;
      out[k] = cleaned;
    }
    return out;
  }
  return value;
}

/** Verifies that serialized rows, manifests, or audit logs contain zero unredacted secret/PII patterns. */
export function assertNoSecrets(value, label = 'payload') {
  const serialized = typeof value === 'string' ? value : JSON.stringify(value);
  for (const { name, re } of FORBIDDEN_SERIALIZED_CHECKS) {
    if (re.test(serialized)) {
      throw new Error(`Redaction violation in ${label}: detected ${name}`);
    }
  }
}

/** Redacts all public and private IPv4 and IPv6 addresses in addition to standard secret/PII patterns. */
export function redactAllIps(text) {
  return redactText(text)
    .replace(ANY_IPV6_RE, '[REDACTED]')
    .replace(ANY_IPV4_RE, '[REDACTED]');
}

/** Verifies that serialized payloads contain zero raw public or private IPv4/IPv6 addresses. */
export function assertNoIpAddresses(value, label = 'payload') {
  const serialized = typeof value === 'string' ? value : JSON.stringify(value);
  if (ANY_IPV6_ASSERT_RE.test(serialized)) {
    throw new Error(`Redaction violation in ${label}: detected IPv6 address`);
  }
  if (ANY_IPV4_ASSERT_RE.test(serialized)) {
    throw new Error(`Redaction violation in ${label}: detected IPv4 address`);
  }
}
