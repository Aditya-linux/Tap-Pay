/**
 * Local Pending-Nonce Manager
 *
 * Serializes EVM nonce allocation + broadcast per wallet address so rapid
 * back-to-back payments never collide on the same pending nonce when RPC nodes
 * lag behind mempool propagation.
 */

const NONCE_RESYNC_PATTERNS = [
  /nonce too low/i,
  /nonce has already been used/i,
  /already known/i,
  /replacement transaction underpriced/i,
  /nonce too high/i,
];

function isNonceError(error: unknown): boolean {
  const msg =
    error instanceof Error
      ? error.message
      : typeof error === 'object' && error !== null && 'message' in error
      ? String((error as {message?: unknown}).message ?? '')
      : String(error ?? '');
  return NONCE_RESYNC_PATTERNS.some(pattern => pattern.test(msg));
}

export class NonceManager {
  private readonly nextByAddress = new Map<string, number>();
  private readonly queues = new Map<string, Promise<void>>();

  private normalize(address: string): string {
    return address.trim().toLowerCase();
  }

  /**
   * Run `fn` exclusively for `address` so concurrent sends from the same wallet
   * allocate and broadcast nonces strictly in order.
   */
  private async withLock<T>(key: string, fn: () => Promise<T>): Promise<T> {
    const prev = this.queues.get(key) ?? Promise.resolve();
    let release!: () => void;
    const next = new Promise<void>(resolve => {
      release = resolve;
    });
    const tail = prev.then(() => next);
    this.queues.set(key, tail);

    await prev;
    try {
      return await fn();
    } finally {
      release();
      if (this.queues.get(key) === tail) {
        this.queues.delete(key);
      }
    }
  }

  /**
   * Atomically allocate the next safe pending nonce for `address` and invoke
   * `broadcast(nonce)`. Advances the local pending watermark only after
   * `broadcast` resolves; on nonce-related RPC errors, clears local state so
   * the next attempt resyncs from the chain.
   */
  async withManagedNonce<T>(
    address: string,
    fetchChainPendingNonce: () => Promise<number>,
    broadcast: (nonce: number) => Promise<T>,
  ): Promise<T> {
    const key = this.normalize(address);
    return this.withLock(key, async () => {
      const chainPending = await fetchChainPendingNonce();
      if (!Number.isSafeInteger(chainPending) || chainPending < 0) {
        throw new Error(`Invalid pending nonce returned by RPC: ${String(chainPending)}`);
      }
      const localNext = this.nextByAddress.get(key);
      const assigned = localNext !== undefined ? Math.max(chainPending, localNext) : chainPending;

      try {
        const result = await broadcast(assigned);
        this.nextByAddress.set(key, assigned + 1);
        return result;
      } catch (error) {
        if (isNonceError(error)) {
          this.nextByAddress.delete(key);
        }
        throw error;
      }
    });
  }

  /** Inspect the locally tracked next pending nonce (for diagnostics/tests). */
  peekNextNonce(address: string): number | undefined {
    return this.nextByAddress.get(this.normalize(address));
  }

  /** Reset tracked nonces for one address or all addresses (e.g. on wallet reset). */
  reset(address?: string): void {
    if (address === undefined) {
      this.nextByAddress.clear();
      return;
    }
    this.nextByAddress.delete(this.normalize(address));
  }
}

export const nonceManager = new NonceManager();
