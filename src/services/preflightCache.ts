/**
 * Zero-Preflight Signing Cache
 *
 * Pre-warms read-only network and EIP-2612 token metadata before an NFC tap occurs
 * so the tap-to-broadcast critical path executes zero blocking preflight RPC reads.
 *
 * - Never stores private keys, mnemonics, or signatures.
 * - Coalesces concurrent requests (single-flight) via TtlLruCache.
 * - Never caches RPC errors; transient failures fall through cleanly.
 */

import {ethers} from 'ethers';
import {TtlLruCache} from '../utils/ttlLruCache';

export interface CachedFeeSnapshot {
  gasPrice: bigint | null;
  maxFeePerGas: bigint | null;
  maxPriorityFeePerGas: bigint | null;
  fetchedAt: number;
}

export interface Eip2612TokenMetadata {
  name: string;
  version: string;
  chainId: bigint;
  domainSeparator: string;
}

const FEE_DATA_TTL_MS = 15_000;
const TOKEN_METADATA_TTL_MS = 30 * 60 * 1000; // Immutable per deployed token contract
const PERMIT_NONCE_TTL_MS = 8_000;

const ERC20_PERMIT_META_ABI = [
  'function name() view returns (string)',
  'function version() view returns (string)',
  'function DOMAIN_SEPARATOR() view returns (bytes32)',
  'function nonces(address owner) view returns (uint256)',
];

const feeDataCache = new TtlLruCache<CachedFeeSnapshot>(16, FEE_DATA_TTL_MS);
const tokenMetadataCache = new TtlLruCache<Eip2612TokenMetadata>(
  64,
  TOKEN_METADATA_TTL_MS,
);
const permitNonceCache = new TtlLruCache<bigint>(128, PERMIT_NONCE_TTL_MS);

/**
 * Fetch fee data with short TTL caching (15s) and single-flight coalescing.
 * Call `warmFeeData(provider)` when opening the Send screen so tap confirmation
 * has a hot fee snapshot ready in <1ms.
 */
export async function getCachedFeeData(
  provider: Pick<ethers.Provider, 'getFeeData'>,
  cacheKey = 'default',
): Promise<CachedFeeSnapshot> {
  return feeDataCache.getOrLoad(cacheKey, async () => {
    const fee = await provider.getFeeData();
    return {
      value: {
        gasPrice: fee.gasPrice ?? null,
        maxFeePerGas: fee.maxFeePerGas ?? null,
        maxPriorityFeePerGas: fee.maxPriorityFeePerGas ?? null,
        fetchedAt: Date.now(),
      },
      cacheable: true,
      ttlMs: FEE_DATA_TTL_MS,
    };
  });
}

/**
 * Best-effort background warmup for fee data. Never throws.
 */
export async function warmFeeData(
  provider: Pick<ethers.Provider, 'getFeeData'>,
  cacheKey = 'default',
): Promise<CachedFeeSnapshot | null> {
  try {
    return await getCachedFeeData(provider, cacheKey);
  } catch {
    return null;
  }
}

/**
 * Fetch immutable EIP-2612 token metadata (`name`, `version`, `DOMAIN_SEPARATOR`, `chainId`)
 * with 30-minute caching. Returns `null` if the token does not support EIP-2612 or if the
 * probe fails transiently (errors are never cached).
 */
export async function getCachedEip2612Metadata(
  runner: ethers.ContractRunner,
  tokenAddress: string,
  chainId: bigint,
): Promise<Eip2612TokenMetadata | null> {
  const key = `${chainId.toString()}:${tokenAddress.trim().toLowerCase()}`;
  const cached = tokenMetadataCache.get(key);
  if (cached.hit) {
    return cached.value;
  }

  try {
    return await tokenMetadataCache.getOrLoad(key, async () => {
      const token = new ethers.Contract(tokenAddress, ERC20_PERMIT_META_ABI, runner);
      const [nameRes, domainRes] = await Promise.allSettled([
        Promise.resolve().then(() => token.name() as Promise<string>),
        Promise.resolve().then(() => token.DOMAIN_SEPARATOR() as Promise<string>),
      ]);
      if (
        nameRes.status !== 'fulfilled' ||
        domainRes.status !== 'fulfilled' ||
        typeof nameRes.value !== 'string' ||
        !nameRes.value ||
        typeof domainRes.value !== 'string'
      ) {
        throw new Error('Token does not support EIP-2612 permit');
      }

      let version = '1';
      if (typeof token.version === 'function') {
        try {
          const v = (await token.version()) as unknown;
          if (typeof v === 'string' && v.trim()) {
            version = v;
          }
        } catch {
          // Most EIP-2612 tokens (OpenZeppelin ERC20Permit) omit version() and use "1".
        }
      }

      return {
        value: {
          name: nameRes.value,
          version,
          chainId,
          domainSeparator: domainRes.value,
        },
        cacheable: true,
        ttlMs: TOKEN_METADATA_TTL_MS,
      };
    });
  } catch {
    return null;
  }
}

/**
 * Fetch an owner's EIP-2612 permit nonce with a short 8s TTL cache.
 * Always invalidate via `invalidatePermitNonce` after a permit payment is submitted.
 */
export async function getCachedPermitNonce(
  runner: ethers.ContractRunner,
  tokenAddress: string,
  ownerAddress: string,
  chainId: bigint,
): Promise<bigint> {
  const key = `${chainId.toString()}:${tokenAddress.trim().toLowerCase()}:${ownerAddress.trim().toLowerCase()}`;
  return permitNonceCache.getOrLoad(key, async () => {
    const token = new ethers.Contract(tokenAddress, ERC20_PERMIT_META_ABI, runner);
    const nonce = (await token.nonces(ownerAddress)) as bigint;
    return {value: BigInt(nonce), cacheable: true, ttlMs: PERMIT_NONCE_TTL_MS};
  });
}

/**
 * Advance or invalidate a cached permit nonce immediately after broadcast so
 * back-to-back permit taps never reuse a spent permit nonce.
 */
export function invalidatePermitNonce(
  tokenAddress: string,
  ownerAddress: string,
  chainId: bigint,
): void {
  const key = `${chainId.toString()}:${tokenAddress.trim().toLowerCase()}:${ownerAddress.trim().toLowerCase()}`;
  permitNonceCache.delete(key);
}

/**
 * Pre-warm both immutable EIP-2612 token metadata and the owner's permit nonce
 * before the physical NFC tap. Best-effort; never throws.
 */
export async function warmErc20PermitPreflight(
  runner: ethers.ContractRunner,
  tokenAddress: string,
  ownerAddress: string,
  chainId: bigint,
): Promise<boolean> {
  try {
    const meta = await getCachedEip2612Metadata(runner, tokenAddress, chainId);
    if (!meta) {
      return false;
    }
    await getCachedPermitNonce(runner, tokenAddress, ownerAddress, chainId);
    return true;
  } catch {
    return false;
  }
}

/**
 * Clear all preflight caches (called on wallet reset or network change).
 */
export function clearPreflightCache(): void {
  feeDataCache.clear();
  tokenMetadataCache.clear();
  permitNonceCache.clear();
}
