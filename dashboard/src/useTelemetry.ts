import { useEffect, useState } from 'react';
import { TelemetryStore } from './telemetryStore';
import type { Envelope, Snapshot } from './types';

export async function readJson<T>(response: Response): Promise<T> {
  const body = await response.text();
  let value: T & { error?: string };
  try { value = JSON.parse(body); }
  catch { throw new Error(`Server returned an invalid response (${response.status})`); }
  if (!response.ok) throw new Error(value.error || `Request failed (${response.status})`);
  return value;
}
export function useTelemetry() {
  const [store] = useState(() => new TelemetryStore());
  const dispatch = store.dispatch.bind(store);
  const [connection, setConnection] = useState('Connecting');
  const [error, setError] = useState('');
  useEffect(() => {
    let socket: WebSocket | undefined;
    let timer: ReturnType<typeof setTimeout>;
    let disposed = false, attempts = 0, receivedSnapshot = false, fallbackUsed = false;
    let awaitingSnapshot = true, watermark = -1;
    const abort = new AbortController();
    const fallback = async () => {
      if (fallbackUsed || receivedSnapshot || disposed) return;
      fallbackUsed = true;
      try {
        const data = await readJson<Snapshot>(await fetch('/api/state', { cache: 'no-store', signal: abort.signal }));
        if (!disposed && !receivedSnapshot) dispatch({ type: 'fallback', data });
      } catch (e) { if (!disposed) setError(`Snapshot fallback: ${(e as Error).message}`); }
    };
    const connect = () => {
      if (disposed) return;
      awaitingSnapshot = true;
      dispatch({ type: 'bootstrap' });
      setConnection(attempts ? 'Reconnecting · stale' : 'Connecting');
      socket = new WebSocket(`${location.protocol === 'https:' ? 'wss:' : 'ws:'}//${location.host}/api/ws`);
      socket.onmessage = event => {
        try {
          const message = JSON.parse(event.data) as Envelope;
          if (message.version !== 1 || !Number.isSafeInteger(message.sequence) || !message.data ||
            !['snapshot', 'run', 'sample', 'traffic', 'batch', 'gap'].includes(message.type)) {
            throw new Error('Unsupported telemetry envelope');
          }
          if (message.type === 'gap') {
            awaitingSnapshot = true; setConnection('Resynchronizing · stale');
            watermark = Math.max(watermark, message.sequence);
            dispatch({ type: 'message', message });
            socket?.send('resync');
            return;
          }
          if (message.type === 'snapshot') {
            if (!awaitingSnapshot && message.sequence <= watermark) return;
            receivedSnapshot = true; awaitingSnapshot = false; attempts = 0;
            watermark = Math.max(message.sequence, message.data.sequence ?? message.sequence);
            setConnection('Live'); setError('');
          } else {
            if (awaitingSnapshot || message.sequence <= watermark) return;
            watermark = message.sequence;
          }
          dispatch({ type: 'message', message });
        } catch (e) {
          setError(`Stream error: ${(e as Error).message}`);
          awaitingSnapshot = true; setConnection('Resynchronizing · stale');
          if (socket?.readyState === WebSocket.OPEN) socket.send('resync');
        }
      };
      socket.onerror = () => { setError('WebSocket unavailable. Retained view is stale; reconnecting automatically.'); void fallback(); };
      socket.onclose = () => {
        if (disposed) return;
        setConnection('Disconnected · stale');
        void fallback();
        timer = setTimeout(connect, Math.min(30000, 500 * 2 ** Math.min(attempts++, 6)));
      };
    };
    connect();
    return () => { disposed = true; clearTimeout(timer); abort.abort(); socket?.close(); };
  }, [store]);
  return { store, connection, error };
}
