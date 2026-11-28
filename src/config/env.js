import 'dotenv/config';

/**
 * FILE: src/config/env.js
 * PURPOSE: Validate process environment variables and return a frozen runtime config
 *          for the WebSocket gateway (Kafka, port, simulator URL).
 * CONNECTS TO: src/index.js (calls loadConfig), src/messaging/KafkaAlertConsumer.js (reads kafka config)
 */

const REQUIRED_VARS = ['KAFKA_BROKER', 'KAFKA_USERNAME', 'KAFKA_PASSWORD', 'TEAM_PREFIX'];
const SASL_MECHANISMS = ['plain', 'scram-sha-256', 'scram-sha-512'];
const DEFAULT_SASL_MECHANISM = 'scram-sha-256';
const DEFAULT_PORT = 8080;
const MAX_PORT = 65535;
const DEFAULT_SIMULATOR_URL = 'http://localhost:8080';
const SIMULATOR_PROTOCOLS = ['http:', 'https:'];

/**
 * Reads a variable as a trimmed string. Unset and whitespace-only values both yield ''.
 * @param {Record<string, string | undefined>} env
 * @param {string} name
 * @returns {string}
 */
function readTrimmed(env, name) {
  const raw = env[name];
  return typeof raw === 'string' ? raw.trim() : '';
}

/**
 * Splits a comma-separated broker list, dropping empty entries.
 * @param {string} raw
 * @returns {string[]}
 */
function parseBrokers(raw) {
  return raw
    .split(',')
    .map((broker) => broker.trim())
    .filter((broker) => broker.length > 0);
}

/**
 * Lists required variables that are unset or blank. KAFKA_BROKER counts as blank
 * when it contains no broker addresses after splitting.
 * @param {Record<string, string | undefined>} env
 * @returns {string[]}
 */
function findMissing(env) {
  return REQUIRED_VARS.filter((name) => {
    if (name === 'KAFKA_BROKER') return parseBrokers(readTrimmed(env, name)).length === 0;
    return readTrimmed(env, name) === '';
  });
}

/**
 * Reads KAFKA_SASL_MECHANISM, trimmed and lower-cased so padded or upper-case values
 * still match. Defaults when unset.
 * @param {Record<string, string | undefined>} env
 * @returns {string}
 */
function readSaslMechanism(env) {
  const mechanism = (readTrimmed(env, 'KAFKA_SASL_MECHANISM') || DEFAULT_SASL_MECHANISM).toLowerCase();
  if (!SASL_MECHANISMS.includes(mechanism)) {
    throw new Error('Invalid environment variable KAFKA_SASL_MECHANISM: must be plain, scram-sha-256 or scram-sha-512');
  }
  return mechanism;
}

/**
 * Reads a true/false flag, case-insensitively. Unset or blank yields the fallback.
 * @param {Record<string, string | undefined>} env
 * @param {string} name
 * @param {boolean} fallback
 * @returns {boolean}
 */
function readBoolean(env, name, fallback) {
  const raw = readTrimmed(env, name).toLowerCase();
  if (raw === '') return fallback;
  if (raw !== 'true' && raw !== 'false') {
    throw new Error(`Invalid environment variable ${name}: must be true or false`);
  }
  return raw === 'true';
}

/**
 * Builds the kafkajs `ssl` option. Plain SASL needs `false`;
 * TLS gets an options object so the certificate policy is explicit.
 * @param {Record<string, string | undefined>} env
 * @returns {false | Readonly<{ rejectUnauthorized: boolean }>}
 */
function readSsl(env) {
  if (!readBoolean(env, 'KAFKA_SSL', false)) return false;
  return Object.freeze({ rejectUnauthorized: readBoolean(env, 'KAFKA_SSL_REJECT_UNAUTHORIZED', false) });
}

/**
 * Reads an optional base-10 integer variable. Rejects signs, decimals and exponents.
 * @param {Record<string, string | undefined>} env
 * @param {string} name
 * @param {number} fallback Used when the variable is unset or blank.
 * @param {{ min: number, max: number, rule: string }} range Bounds and a human-readable rule for errors.
 * @returns {number}
 */
function readInteger(env, name, fallback, { min, max, rule }) {
  const raw = readTrimmed(env, name);
  if (raw === '') return fallback;
  const value = Number(raw);
  if (!/^\d+$/.test(raw) || !Number.isSafeInteger(value) || value < min || value > max) {
    throw new Error(`Invalid environment variable ${name}: must be ${rule}`);
  }
  return value;
}

/**
 * Reads SIMULATOR_URL. Must parse as an absolute http or https URL; trailing slashes
 * are removed so callers can append paths directly. Error messages never echo the value.
 * @param {Record<string, string | undefined>} env
 * @returns {string}
 */
function readSimulatorUrl(env) {
  const raw = readTrimmed(env, 'SIMULATOR_URL') || DEFAULT_SIMULATOR_URL;
  let parsed;
  try {
    parsed = new URL(raw);
  } catch {
    throw new Error('Invalid environment variable SIMULATOR_URL: must be an absolute http or https URL');
  }
  if (!SIMULATOR_PROTOCOLS.includes(parsed.protocol)) {
    throw new Error('Invalid environment variable SIMULATOR_URL: must be an absolute http or https URL');
  }
  return raw.replace(/\/+$/, '');
}

/**
 * Validates environment variables and builds the runtime config.
 * Error messages name variables only, never their values.
 * @param {Record<string, string | undefined>} [env=process.env]
 * @returns {Readonly<{ kafka: Readonly<{ brokers: readonly string[], ssl: false | Readonly<{ rejectUnauthorized: boolean }>, sasl: Readonly<{ mechanism: string, username: string, password: string }> }>, teamPrefix: string, port: number, simulatorUrl: string }>}
 * @throws {Error} When a required variable is missing or any optional variable is invalid.
 */
export function loadConfig(env = process.env) {
  const missing = findMissing(env);
  if (missing.length > 0) {
    throw new Error(`Missing required environment variables: ${missing.join(', ')}`);
  }

  // Password is kept untrimmed: leading or trailing spaces may be part of the secret.
  return Object.freeze({
    kafka: Object.freeze({
      brokers: Object.freeze(parseBrokers(readTrimmed(env, 'KAFKA_BROKER'))),
      ssl: readSsl(env),
      sasl: Object.freeze({
        mechanism: readSaslMechanism(env),
        username: readTrimmed(env, 'KAFKA_USERNAME'),
        password: env.KAFKA_PASSWORD,
      }),
    }),
    teamPrefix: readTrimmed(env, 'TEAM_PREFIX'),
    port: readInteger(env, 'PORT', DEFAULT_PORT, { min: 1, max: MAX_PORT, rule: 'an integer from 1 to 65535' }),
    simulatorUrl: readSimulatorUrl(env),
  });
}
