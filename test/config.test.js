/**
 * FILE: test/config.test.js
 * PURPOSE: Verify loadConfig defaults, validation messages, SSL and SASL normalisation, broker parsing,
 * and that secret values are never echoed in error messages.
 * CONNECTS TO: src/config/env.js (loadConfig)
 */
import { describe, it } from 'node:test';
import assert from 'node:assert/strict';
import { loadConfig } from '../src/config/env.js';

/** Minimal valid environment. Tests copy it and override or delete keys. */
const BASE_ENV = Object.freeze({
  KAFKA_BROKER: 'b1:9093',
  KAFKA_USERNAME: 'u',
  KAFKA_PASSWORD: 'p',
  TEAM_PREFIX: 'team',
});

/**
 * Builds an env from BASE_ENV with overrides. A value of undefined removes the key.
 * @param {Record<string, string | undefined>} over
 * @returns {Record<string, string>}
 */
function envWith(over = {}) {
  const env = { ...BASE_ENV, ...over };
  for (const key of Object.keys(env)) {
    if (env[key] === undefined) delete env[key];
  }
  return env;
}

describe('loadConfig defaults', () => {
  it('defaults SIMULATOR_URL to http://localhost:8080 and PORT to 8080', () => {
    const config = loadConfig(envWith());
    assert.equal(config.simulatorUrl, 'http://localhost:8080');
    assert.equal(config.port, 8080);
  });

  it('defaults KAFKA_SSL to false and the SASL mechanism to scram-sha-256', () => {
    const config = loadConfig(envWith());
    assert.equal(config.kafka.ssl, false);
    assert.equal(config.kafka.sasl.mechanism, 'scram-sha-256');
  });

  it('returns a frozen config with the required fields', () => {
    const config = loadConfig(envWith());
    assert.equal(Object.isFrozen(config), true);
    assert.equal(config.teamPrefix, 'team');
    assert.equal(config.kafka.sasl.username, 'u');
    assert.equal(config.kafka.sasl.password, 'p');
  });
});

describe('loadConfig SIMULATOR_URL', () => {
  it('strips trailing slashes', () => {
    const config = loadConfig(envWith({ SIMULATOR_URL: 'http://sim.local:9000//' }));
    assert.equal(config.simulatorUrl, 'http://sim.local:9000');
  });

  it('accepts https', () => {
    const config = loadConfig(envWith({ SIMULATOR_URL: 'https://sim.example.com' }));
    assert.equal(config.simulatorUrl, 'https://sim.example.com');
  });

  it('rejects a non-http protocol and names the variable', () => {
    assert.throws(() => loadConfig(envWith({ SIMULATOR_URL: 'ftp://sim.local' })), /SIMULATOR_URL/);
  });

  it('rejects an unparseable value and names the variable', () => {
    assert.throws(() => loadConfig(envWith({ SIMULATOR_URL: 'not a url' })), /SIMULATOR_URL/);
  });
});

describe('loadConfig KAFKA_SSL', () => {
  it('maps KAFKA_SSL=true to an object with rejectUnauthorized false by default', () => {
    const config = loadConfig(envWith({ KAFKA_SSL: 'true' }));
    assert.deepEqual(config.kafka.ssl, { rejectUnauthorized: false });
  });

  it('sets rejectUnauthorized true only when KAFKA_SSL_REJECT_UNAUTHORIZED is exactly true', () => {
    const config = loadConfig(envWith({ KAFKA_SSL: 'true', KAFKA_SSL_REJECT_UNAUTHORIZED: 'true' }));
    assert.deepEqual(config.kafka.ssl, { rejectUnauthorized: true });
  });

  it('accepts a padded, upper-case TRUE', () => {
    const config = loadConfig(envWith({ KAFKA_SSL: ' TRUE ' }));
    assert.deepEqual(config.kafka.ssl, { rejectUnauthorized: false });
  });

  it('rejects a value other than true or false and names the variable', () => {
    assert.throws(() => loadConfig(envWith({ KAFKA_SSL: 'yes' })), /KAFKA_SSL/);
  });
});

describe('loadConfig KAFKA_SASL_MECHANISM', () => {
  it('normalises case and whitespace', () => {
    const config = loadConfig(envWith({ KAFKA_SASL_MECHANISM: ' SCRAM-SHA-512 ' }));
    assert.equal(config.kafka.sasl.mechanism, 'scram-sha-512');
  });

  it('accepts plain', () => {
    const config = loadConfig(envWith({ KAFKA_SASL_MECHANISM: 'PLAIN' }));
    assert.equal(config.kafka.sasl.mechanism, 'plain');
  });

  it('rejects an unsupported mechanism and names the variable', () => {
    assert.throws(() => loadConfig(envWith({ KAFKA_SASL_MECHANISM: 'oauthbearer' })), /KAFKA_SASL_MECHANISM/);
  });
});

describe('loadConfig PORT and brokers', () => {
  it('parses an explicit PORT as an integer', () => {
    assert.equal(loadConfig(envWith({ PORT: '9000' })).port, 9000);
  });

  it('rejects a non-numeric PORT and names the variable', () => {
    assert.throws(() => loadConfig(envWith({ PORT: 'abc' })), /PORT/);
  });

  it('splits brokers on commas, trims them and drops empties', () => {
    const config = loadConfig(envWith({ KAFKA_BROKER: 'b1:9093, ,b2:9093 ,' }));
    assert.deepEqual(config.kafka.brokers, ['b1:9093', 'b2:9093']);
  });

  it('keeps the password untrimmed', () => {
    const config = loadConfig(envWith({ KAFKA_PASSWORD: ' p ' }));
    assert.equal(config.kafka.sasl.password, ' p ');
  });
});

describe('loadConfig missing required variables', () => {
  for (const name of ['KAFKA_BROKER', 'KAFKA_USERNAME', 'KAFKA_PASSWORD', 'TEAM_PREFIX']) {
    it(`names ${name} when it is missing`, () => {
      assert.throws(() => loadConfig(envWith({ [name]: undefined })), new RegExp(name));
    });
  }

  it('does not echo a supplied secret when another variable is missing', () => {
    const secret = 'super-secret-pw-123';
    let message = '';
    try {
      loadConfig(envWith({ KAFKA_BROKER: undefined, KAFKA_PASSWORD: secret }));
    } catch (err) {
      message = err.message;
    }
    assert.match(message, /KAFKA_BROKER/);
    assert.equal(message.includes(secret), false);
  });
});
