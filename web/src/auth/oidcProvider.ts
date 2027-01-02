import { UserManager, WebStorageStateStore, type StateStore } from 'oidc-client-ts';
import type { OidcRuntimeConfig } from '../config/runtimeConfig';
import {
  buildSessionKey,
  inspectAccessTokenForHints,
  type AuthProviderAdapter,
  type AuthSession,
} from './types';

export const OIDC_TX_STATE_PREFIX = 'ew.oidc.tx.';
export const DEFAULT_OIDC_TX_TTL_MS = 5 * 60 * 1000;

/**
 * Pure in-memory Storage implementation so OIDC access/ID/refresh tokens are
 * never written to browser localStorage or sessionStorage (Decision AE-1).
 */
class InMemoryStorage implements Storage {
  private readonly store = new Map<string, string>();

  get length(): number {
    return this.store.size;
  }

  clear(): void {
    this.store.clear();
  }

  getItem(key: string): string | null {
    return this.store.get(key) ?? null;
  }

  key(index: number): string | null {
    return Array.from(this.store.keys())[index] ?? null;
  }

  removeItem(key: string): void {
    this.store.delete(key);
  }

  setItem(key: string, value: string): void {
    this.store.set(key, value);
  }
}

interface StoredTransactionEnvelope {
  v: string;
  exp: number;
}

export interface SessionTransactionStateStoreOptions {
  storage?: Storage;
  prefix?: string;
  ttlMs?: number;
  now?: () => number;
}

function resolveSessionStorage(): Storage {
  if (typeof window !== 'undefined') {
    try {
      return window.sessionStorage;
    } catch {
      // Fall back to in-memory storage if sessionStorage is blocked by browser policy.
    }
  }
  return new InMemoryStorage();
}

function assertNotTokenPayload(rawValue: string): void {
  try {
    const parsed = JSON.parse(rawValue) as unknown;
    if (typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)) {
      const obj = parsed as Record<string, unknown>;
      if ('access_token' in obj || 'id_token' in obj || 'refresh_token' in obj) {
        throw new Error('Refusing to persist OIDC tokens in transaction stateStore');
      }
    }
  } catch (err) {
    if (err instanceof Error && err.message.startsWith('Refusing to persist OIDC tokens')) {
      throw err;
    }
    // Non-JSON opaque strings are permitted as transaction state values.
  }
}

/**
 * Isolated, session-scoped, bounded-TTL StateStore for short-lived OIDC
 * Authorization Code + PKCE transaction state (state, nonce, code_verifier)
 * that must survive a full-page browser redirect to the IdP and back.
 *
 * Tokens are NEVER stored here; they remain strictly in-memory via userStore.
 */
export class SessionTransactionStateStore implements StateStore {
  private readonly storage: Storage;
  private readonly prefix: string;
  private readonly ttlMs: number;
  private readonly now: () => number;

  constructor(options: SessionTransactionStateStoreOptions = {}) {
    this.storage = options.storage ?? resolveSessionStorage();
    this.prefix = options.prefix ?? OIDC_TX_STATE_PREFIX;
    this.ttlMs = options.ttlMs ?? DEFAULT_OIDC_TX_TTL_MS;
    this.now = options.now ?? (() => Date.now());
  }

  private fullKey(key: string): string {
    return `${this.prefix}${key}`;
  }

  private parseEnvelope(raw: string | null): StoredTransactionEnvelope | null {
    if (!raw) {
      return null;
    }
    try {
      const parsed = JSON.parse(raw) as Partial<StoredTransactionEnvelope>;
      if (typeof parsed.v === 'string' && typeof parsed.exp === 'number' && Number.isFinite(parsed.exp)) {
        return { v: parsed.v, exp: parsed.exp };
      }
    } catch {
      // Malformed envelope treated as invalid and pruned.
    }
    return null;
  }

  pruneExpired(): void {
    const nowMs = this.now();
    const keysToRemove: string[] = [];
    for (let i = 0; i < this.storage.length; i += 1) {
      const k = this.storage.key(i);
      if (!k || !k.startsWith(this.prefix)) {
        continue;
      }
      const env = this.parseEnvelope(this.storage.getItem(k));
      if (!env || env.exp <= nowMs) {
        keysToRemove.push(k);
      }
    }
    for (const k of keysToRemove) {
      this.storage.removeItem(k);
    }
  }

  clearAll(): void {
    const keysToRemove: string[] = [];
    for (let i = 0; i < this.storage.length; i += 1) {
      const k = this.storage.key(i);
      if (k && k.startsWith(this.prefix)) {
        keysToRemove.push(k);
      }
    }
    for (const k of keysToRemove) {
      this.storage.removeItem(k);
    }
  }

  async set(key: string, value: string): Promise<void> {
    assertNotTokenPayload(value);
    this.pruneExpired();
    const envelope: StoredTransactionEnvelope = {
      v: value,
      exp: this.now() + this.ttlMs,
    };
    this.storage.setItem(this.fullKey(key), JSON.stringify(envelope));
  }

  async get(key: string): Promise<string | null> {
    const fk = this.fullKey(key);
    const env = this.parseEnvelope(this.storage.getItem(fk));
    if (!env || env.exp <= this.now()) {
      this.storage.removeItem(fk);
      return null;
    }
    return env.v;
  }

  async remove(key: string): Promise<string | null> {
    const fk = this.fullKey(key);
    const raw = this.storage.getItem(fk);
    // Always remove immediately to enforce one-time consumption.
    this.storage.removeItem(fk);
    const env = this.parseEnvelope(raw);
    if (!env || env.exp <= this.now()) {
      return null;
    }
    return env.v;
  }

  async getAllKeys(): Promise<string[]> {
    this.pruneExpired();
    const keys: string[] = [];
    for (let i = 0; i < this.storage.length; i += 1) {
      const k = this.storage.key(i);
      if (k && k.startsWith(this.prefix)) {
        keys.push(k.slice(this.prefix.length));
      }
    }
    return keys;
  }
}

export interface OidcPkceProviderOptions {
  transactionStorage?: Storage;
  transactionTtlMs?: number;
  now?: () => number;
}

export class OidcPkceAuthProvider implements AuthProviderAdapter {
  readonly mode = 'oidc_pkce' as const;
  private readonly manager: UserManager;
  private readonly memoryStorage = new InMemoryStorage();
  private readonly transactionStore: SessionTransactionStateStore;
  private epoch = 0;
  private inflightCallback: { url: string; promise: Promise<AuthSession | null> } | null = null;
  private completedCallbackUrl: string | null = null;

  constructor(cfg: OidcRuntimeConfig, options: OidcPkceProviderOptions = {}) {
    this.transactionStore = new SessionTransactionStateStore({
      storage: options.transactionStorage,
      ttlMs: options.transactionTtlMs,
      now: options.now,
    });
    this.transactionStore.pruneExpired();

    this.manager = new UserManager({
      authority: cfg.authority,
      client_id: cfg.client_id,
      redirect_uri: cfg.redirect_uri,
      post_logout_redirect_uri: cfg.post_logout_redirect_uri,
      response_type: 'code',
      scope: cfg.scope,
      extraQueryParams: cfg.audience ? { audience: cfg.audience } : undefined,
      // Tokens and user profile remain strictly in-memory (Decision AE-1).
      userStore: new WebStorageStateStore({ store: this.memoryStorage }),
      // Short-lived PKCE/state/nonce transaction state survives full-page IdP redirect via isolated sessionStorage.
      stateStore: this.transactionStore,
      automaticSilentRenew: false,
      loadUserInfo: false,
    });
  }

  private toSession(accessToken: string): AuthSession {
    const principal = inspectAccessTokenForHints(accessToken);
    this.epoch += 1;
    return {
      sessionKey: buildSessionKey(principal, this.epoch),
      principal,
    };
  }

  async init(): Promise<AuthSession | null> {
    this.transactionStore.pruneExpired();
    const user = await this.manager.getUser();
    if (!user || user.expired || !user.access_token) {
      return null;
    }
    return this.toSession(user.access_token);
  }

  async getAccessToken(): Promise<string | null> {
    const user = await this.manager.getUser();
    if (!user || user.expired || !user.access_token) {
      return null;
    }
    // Defensive check: ensure an ID token is never sent as Bearer access token.
    inspectAccessTokenForHints(user.access_token);
    return user.access_token;
  }

  async signIn(): Promise<AuthSession | null> {
    this.completedCallbackUrl = null;
    this.transactionStore.pruneExpired();
    await this.manager.signinRedirect();
    return null;
  }

  async handleCallback(callbackUrl?: string): Promise<AuthSession | null> {
    const url = callbackUrl ?? (typeof window !== 'undefined' ? window.location.href : '');
    if (this.inflightCallback && this.inflightCallback.url === url) {
      return this.inflightCallback.promise;
    }
    if (this.completedCallbackUrl === url && url !== '') {
      return this.init();
    }

    this.transactionStore.pruneExpired();
    const promise = (async () => {
      try {
        const user = await this.manager.signinRedirectCallback(callbackUrl);
        if (!user.access_token) {
          throw new Error('OIDC token response did not include an access_token');
        }
        const session = this.toSession(user.access_token);
        if (url !== '') {
          this.completedCallbackUrl = url;
        }
        return session;
      } catch (err) {
        this.transactionStore.pruneExpired();
        throw err;
      } finally {
        if (this.inflightCallback?.url === url) {
          this.inflightCallback = null;
        }
      }
    })();

    this.inflightCallback = { url, promise };
    return promise;
  }

  async signOut(): Promise<void> {
    this.inflightCallback = null;
    this.completedCallbackUrl = null;
    await this.manager.removeUser();
    this.memoryStorage.clear();
    this.transactionStore.clearAll();
    this.epoch += 1;
  }
}

