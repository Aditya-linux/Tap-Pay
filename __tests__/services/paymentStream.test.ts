import {MONAD_CONFIG} from '../../src/config/monad';
import {
  getPaymentStreamUrl,
  parsePaymentStreamHint,
  setPaymentStreamUrl,
  subscribeToPaymentStream,
  validatePaymentStreamUrl,
  type WebSocketLike,
} from '../../src/services/paymentStream';

const RECEIVER = '0x1111111111111111111111111111111111111111';
const SENDER = '0x2222222222222222222222222222222222222222';
const TX_HASH = `0x${'ab'.repeat(32)}`;
const SESSION_HASH = `0x${'cd'.repeat(32)}`;

function createMockSocket(): WebSocketLike & {
  sent: string[];
  closed: boolean;
  triggerOpen: () => void;
  triggerMessage: (payload: unknown) => void;
  triggerClose: () => void;
} {
  const sock: WebSocketLike & {
    sent: string[];
    closed: boolean;
    triggerOpen: () => void;
    triggerMessage: (payload: unknown) => void;
    triggerClose: () => void;
  } = {
    readyState: 0,
    sent: [],
    closed: false,
    onopen: null,
    onmessage: null,
    onerror: null,
    onclose: null,
    send(data: string) {
      sock.sent.push(data);
    },
    close() {
      sock.closed = true;
      sock.readyState = 3;
    },
    triggerOpen() {
      sock.readyState = 1;
      sock.onopen?.({});
    },
    triggerMessage(payload: unknown) {
      sock.onmessage?.({
        data: typeof payload === 'string' ? payload : JSON.stringify(payload),
      });
    },
    triggerClose() {
      sock.readyState = 3;
      sock.onclose?.({});
    },
  };
  return sock;
}

afterEach(() => {
  setPaymentStreamUrl(null);
  jest.useRealTimers();
});

describe('paymentStream URL validation', () => {
  it('accepts encrypted wss:// URLs and rejects insecure or malformed URLs', () => {
    expect(validatePaymentStreamUrl('wss://stream.tappay.xyz/ws')).toEqual({
      ok: true,
      url: 'wss://stream.tappay.xyz/ws',
    });
    expect(validatePaymentStreamUrl('ws://stream.tappay.xyz/ws').ok).toBe(false);
    expect(validatePaymentStreamUrl('https://stream.tappay.xyz/ws').ok).toBe(false);
    expect(validatePaymentStreamUrl('wss://user:pass@stream.tappay.xyz/ws').ok).toBe(false);
    expect(validatePaymentStreamUrl('').ok).toBe(false);
  });

  it('stores and clears the configured stream URL', () => {
    expect(getPaymentStreamUrl()).toBeNull();
    expect(setPaymentStreamUrl('wss://stream.tappay.xyz/ws')).toEqual({ok: true});
    expect(getPaymentStreamUrl()).toBe('wss://stream.tappay.xyz/ws');
    expect(setPaymentStreamUrl(null)).toEqual({ok: true});
    expect(getPaymentStreamUrl()).toBeNull();
  });
});

describe('parsePaymentStreamHint', () => {
  const validPayload = {
    type: 'payment_logged',
    chainId: MONAD_CONFIG.chainId,
    from: SENDER,
    to: RECEIVER,
    tokenSymbol: 'AUSD',
    amountWei: '5000000',
    sessionIdHash: SESSION_HASH,
    txHash: TX_HASH,
    blockNumber: 123456,
  };

  it('parses a valid matching hint', () => {
    const hint = parsePaymentStreamHint(JSON.stringify(validPayload), {
      address: RECEIVER,
      sessionIdHash: SESSION_HASH,
      expectedAmountWei: 5000000n,
      expectedTokenSymbol: 'AUSD',
    });
    expect(hint).toMatchObject({
      chainId: MONAD_CONFIG.chainId,
      from: SENDER,
      to: RECEIVER,
      tokenSymbol: 'AUSD',
      amountWei: 5000000n,
      sessionIdHash: SESSION_HASH,
      txHash: TX_HASH,
      blockNumber: 123456,
    });
  });

  it('rejects wrong chain, wrong recipient, mismatched session, or mismatched amount/token', () => {
    expect(
      parsePaymentStreamHint(JSON.stringify({...validPayload, chainId: 1}), {address: RECEIVER}),
    ).toBeNull();
    expect(
      parsePaymentStreamHint(JSON.stringify({...validPayload, to: SENDER}), {address: RECEIVER}),
    ).toBeNull();
    expect(
      parsePaymentStreamHint(JSON.stringify({...validPayload, sessionIdHash: `0x${'00'.repeat(32)}`}), {
        address: RECEIVER,
        sessionIdHash: SESSION_HASH,
      }),
    ).toBeNull();
    expect(
      parsePaymentStreamHint(JSON.stringify({...validPayload, amountWei: '999'}), {
        address: RECEIVER,
        expectedAmountWei: 5000000n,
      }),
    ).toBeNull();
    expect(
      parsePaymentStreamHint(JSON.stringify({...validPayload, tokenSymbol: 'MON'}), {
        address: RECEIVER,
        expectedTokenSymbol: 'AUSD',
      }),
    ).toBeNull();
    expect(parsePaymentStreamHint('not json', {address: RECEIVER})).toBeNull();
  });
});

describe('subscribeToPaymentStream', () => {
  it('returns null immediately when no gateway URL is configured', () => {
    const handle = subscribeToPaymentStream(
      {address: RECEIVER},
      {onHint: jest.fn()},
    );
    expect(handle).toBeNull();
  });

  it('subscribes on open, delivers valid hints, reconnects on drop, and cleans up on abort', () => {
    jest.useFakeTimers();
    const sockets: ReturnType<typeof createMockSocket>[] = [];
    const onHint = jest.fn();
    const onStatusChange = jest.fn();
    const controller = new AbortController();

    const handle = subscribeToPaymentStream(
      {
        address: RECEIVER,
        sessionIdHash: SESSION_HASH,
        url: 'wss://stream.tappay.xyz/ws',
      },
      {onHint, onStatusChange},
      controller.signal,
      () => {
        const s = createMockSocket();
        sockets.push(s);
        return s;
      },
    );

    expect(handle).not.toBeNull();
    expect(sockets).toHaveLength(1);
    expect(handle?.isConnected()).toBe(false);

    sockets[0].triggerOpen();
    expect(handle?.isConnected()).toBe(true);
    expect(onStatusChange).toHaveBeenLastCalledWith(true);
    expect(JSON.parse(sockets[0].sent[0])).toEqual({
      type: 'subscribe',
      chainId: MONAD_CONFIG.chainId,
      address: RECEIVER.toLowerCase(),
      sessionIdHash: SESSION_HASH,
    });

    // Valid hint triggers callback; heartbeat is ignored.
    sockets[0].triggerMessage({type: 'pong'});
    sockets[0].triggerMessage({
      type: 'payment_logged',
      chainId: MONAD_CONFIG.chainId,
      from: SENDER,
      to: RECEIVER,
      amountWei: '1000',
      sessionIdHash: SESSION_HASH,
      txHash: TX_HASH,
      blockNumber: 42,
    });
    expect(onHint).toHaveBeenCalledTimes(1);

    // Drop triggers reconnect after backoff.
    sockets[0].triggerClose();
    expect(handle?.isConnected()).toBe(false);
    jest.advanceTimersByTime(1000);
    expect(sockets).toHaveLength(2);

    // Abort closes active socket and prevents further reconnects.
    controller.abort();
    expect(sockets[1].closed).toBe(true);
    jest.advanceTimersByTime(30_000);
    expect(sockets).toHaveLength(2);
  });
});
