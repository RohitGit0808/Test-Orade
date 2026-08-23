import { useEffect, useRef, useState, useCallback } from 'react';
import type { TestEvent, WsMessage } from './types';

const WS_BASE = `ws://${window.location.hostname}:8080`;

export function useWebSocket(suiteId: string | null) {
  const [events, setEvents] = useState<TestEvent[]>([]);
  const [connected, setConnected] = useState(false);
  const wsRef = useRef<WebSocket | null>(null);

  useEffect(() => {
    const path = suiteId ? `/ws/suites/${suiteId}/events` : '/ws/events';
    const ws = new WebSocket(WS_BASE + path);
    wsRef.current = ws;

    ws.onopen = () => setConnected(true);
    ws.onclose = () => setConnected(false);
    ws.onerror = () => setConnected(false);

    ws.onmessage = (msgEvent) => {
      try {
        const msg: WsMessage = JSON.parse(msgEvent.data);
        if (msg.type === 'event' && msg.event) {
          setEvents((prev) => [msg.event!, ...prev].slice(0, 500));
        }
      } catch {
        // ignore parse errors
      }
    };

    return () => {
      ws.close();
    };
  }, [suiteId]);

  const clearEvents = useCallback(() => setEvents([]), []);

  return { events, connected, clearEvents };
}

// Simple polling hook for REST data
export function usePolling<T>(url: string, intervalMs = 3000) {
  const [data, setData] = useState<T | null>(null);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    let cancelled = false;
    const fetchData = async () => {
      try {
        const resp = await fetch(url);
        if (!resp.ok) throw new Error(`HTTP ${resp.status}`);
        const json = await resp.json();
        if (!cancelled) {
          setData(json);
          setError(null);
        }
      } catch (err: any) {
        if (!cancelled) setError(err.message);
      } finally {
        if (!cancelled) setLoading(false);
      }
    };

    fetchData();
    const timer = setInterval(fetchData, intervalMs);
    return () => {
      cancelled = true;
      clearInterval(timer);
    };
  }, [url, intervalMs]);

  return { data, loading, error };
}
