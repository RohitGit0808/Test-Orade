import React, { useState } from 'react';
import { usePolling, useWebSocket } from './hooks';
import type { TestSuite, Worker, TestEvent } from './types';
import { BarChart, Bar, XAxis, YAxis, Tooltip, ResponsiveContainer, Cell } from 'recharts';

const API = 'http://localhost:8080/api/v1';

// ── Styles ────────────────────────────────────────────────────────────────────
const s: Record<string, React.CSSProperties> = {
  app: { minHeight: '100vh', background: '#0f1117', color: '#e2e8f0', fontFamily: 'inherit' },
  header: {
    background: '#1a1d27', borderBottom: '1px solid #2d3748',
    padding: '0 24px', display: 'flex', alignItems: 'center',
    justifyContent: 'space-between', height: 56,
  },
  logo: { fontSize: 20, fontWeight: 700, color: '#7c3aed', letterSpacing: '-0.5px' },
  dot: { width: 8, height: 8, borderRadius: '50%', display: 'inline-block', marginRight: 6 },
  main: { padding: 24, maxWidth: 1400, margin: '0 auto' },
  grid: { display: 'grid', gridTemplateColumns: 'repeat(auto-fit,minmax(220px,1fr))', gap: 16, marginBottom: 24 },
  card: {
    background: '#1a1d27', border: '1px solid #2d3748',
    borderRadius: 12, padding: 20,
  },
  cardTitle: { fontSize: 13, color: '#94a3b8', textTransform: 'uppercase', letterSpacing: '0.05em', marginBottom: 8 },
  cardValue: { fontSize: 32, fontWeight: 700 },
  section: { marginBottom: 32 },
  sectionTitle: { fontSize: 18, fontWeight: 600, marginBottom: 16 },
  table: { width: '100%', borderCollapse: 'collapse' as const },
  th: { textAlign: 'left' as const, padding: '10px 12px', color: '#94a3b8', fontSize: 12, borderBottom: '1px solid #2d3748', textTransform: 'uppercase' as const },
  td: { padding: '12px', borderBottom: '1px solid #1e2533', fontSize: 13, verticalAlign: 'middle' as const },
  badge: (status: string): React.CSSProperties => ({
    display: 'inline-block', padding: '2px 10px', borderRadius: 99,
    fontSize: 11, fontWeight: 600, textTransform: 'uppercase',
    background: badgeBg(status), color: badgeText(status),
  }),
  eventFeed: {
    background: '#1a1d27', border: '1px solid #2d3748', borderRadius: 12,
    height: 300, overflowY: 'auto', padding: 12, fontFamily: 'monospace', fontSize: 12,
  },
  row: { display: 'flex', gap: 24 },
  col: { flex: 1, minWidth: 0 },
  btn: {
    background: '#7c3aed', color: '#fff', border: 'none',
    padding: '8px 18px', borderRadius: 8, cursor: 'pointer', fontWeight: 600,
  },
  input: {
    background: '#1e2533', border: '1px solid #2d3748', color: '#e2e8f0',
    padding: '8px 12px', borderRadius: 8, width: '100%', marginBottom: 8, fontSize: 13,
  },
};

function badgeBg(status: string) {
  const m: Record<string, string> = {
    passed: '#064e3b', completed: '#064e3b',
    failed: '#7f1d1d',
    running: '#1e3a5f',
    queued: '#312e42',
    skipped: '#1c1c2e',
    idle: '#064e3b',
    busy: '#1e3a5f',
    cancelled: '#4b5563',
  };
  return m[status] ?? '#2d3748';
}
function badgeText(status: string) {
  const m: Record<string, string> = {
    passed: '#34d399', completed: '#34d399',
    failed: '#f87171',
    running: '#60a5fa',
    queued: '#a78bfa',
    skipped: '#94a3b8',
    idle: '#34d399',
    busy: '#60a5fa',
    cancelled: '#9ca3af',
  };
  return m[status] ?? '#e2e8f0';
}

// ── StatCard ──────────────────────────────────────────────────────────────────
function StatCard({ title, value, color }: { title: string; value: number | string; color?: string }) {
  return (
    <div style={s.card}>
      <div style={s.cardTitle}>{title}</div>
      <div style={{ ...s.cardValue, color: color ?? '#e2e8f0' }}>{value}</div>
    </div>
  );
}

// ── SuiteRow ─────────────────────────────────────────────────────────────────
function SuiteRow({ suite, onSelect }: { suite: TestSuite; onSelect: (s: TestSuite) => void }) {
  const pct = suite.total_tests > 0
    ? Math.round((suite.completed_tests / suite.total_tests) * 100)
    : 0;

  return (
    <tr style={{ cursor: 'pointer' }} onClick={() => onSelect(suite)}>
      <td style={s.td}><span style={{ color: '#7c3aed', fontFamily: 'monospace', fontSize: 11 }}>{suite.id.slice(0, 8)}…</span></td>
      <td style={s.td}>{suite.name}</td>
      <td style={s.td}><span style={s.badge(suite.status)}>{suite.status}</span></td>
      <td style={s.td}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
          <div style={{ flex: 1, background: '#2d3748', borderRadius: 99, height: 6, overflow: 'hidden' }}>
            <div style={{ width: `${pct}%`, height: '100%', background: '#7c3aed', transition: 'width 0.3s' }} />
          </div>
          <span style={{ fontSize: 11, color: '#94a3b8' }}>{suite.completed_tests}/{suite.total_tests}</span>
        </div>
      </td>
      <td style={s.td}><span style={{ color: '#34d399' }}>✓ {suite.passed_tests}</span> &nbsp; <span style={{ color: '#f87171' }}>✗ {suite.failed_tests}</span></td>
      <td style={s.td} onClick={async (e) => {
        e.stopPropagation();
        await fetch(`${API}/test-suites/${suite.id}/cancel`, { method: 'POST' });
      }}>
        {suite.status === 'running' && <button style={{ ...s.btn, background: '#7f1d1d', fontSize: 11, padding: '4px 10px' }}>Cancel</button>}
      </td>
    </tr>
  );
}

// ── EventLine ─────────────────────────────────────────────────────────────────
function EventLine({ evt }: { evt: TestEvent }) {
  const color = evt.status === 'passed' ? '#34d399'
    : evt.status === 'failed' ? '#f87171'
    : evt.event_type === 'suite_started' ? '#7c3aed'
    : '#94a3b8';

  return (
    <div style={{ marginBottom: 4, color }}>
      [{new Date(evt.timestamp).toLocaleTimeString()}]
      {' '}{evt.event_type.toUpperCase()}
      {evt.test_name ? ` · ${evt.test_name}` : ''}
      {evt.duration_ms ? ` (${evt.duration_ms}ms)` : ''}
      {evt.failure_reason ? ` — ${evt.failure_reason}` : ''}
    </div>
  );
}

// ── Submit Modal ──────────────────────────────────────────────────────────────
function SubmitModal({ onClose, onSubmit }: { onClose: () => void; onSubmit: (name: string, tests: string) => void }) {
  const [name, setName] = useState('smoke-tests');
  const [tests, setTests] = useState(`[{"name":"sample-test","type":"playwright","file":"tests/sample.spec.ts","timeout_sec":60}]`);

  return (
    <div style={{
      position: 'fixed', inset: 0, background: 'rgba(0,0,0,0.6)',
      display: 'flex', alignItems: 'center', justifyContent: 'center', zIndex: 100,
    }}>
      <div style={{ ...s.card, width: 480, padding: 28 }}>
        <h3 style={{ marginBottom: 16, fontSize: 16 }}>Submit Test Suite</h3>
        <label style={{ ...s.cardTitle, display: 'block', marginBottom: 4 }}>Suite Name</label>
        <input style={s.input} value={name} onChange={e => setName(e.target.value)} />
        <label style={{ ...s.cardTitle, display: 'block', marginBottom: 4 }}>Tests (JSON array)</label>
        <textarea
          style={{ ...s.input, height: 120, resize: 'vertical', fontFamily: 'monospace' }}
          value={tests}
          onChange={e => setTests(e.target.value)}
        />
        <div style={{ display: 'flex', gap: 8, marginTop: 8 }}>
          <button style={s.btn} onClick={() => onSubmit(name, tests)}>Submit</button>
          <button style={{ ...s.btn, background: '#2d3748' }} onClick={onClose}>Cancel</button>
        </div>
      </div>
    </div>
  );
}

// ── Main App ──────────────────────────────────────────────────────────────────
export default function App() {
  const { data: suitesData, loading } = usePolling<{ suites: TestSuite[]; queue_depth: number }>(`${API}/test-suites`, 3000);
  const { data: workersData } = usePolling<{ workers: Worker[] }>(`${API}/workers`, 5000);
  const { events, connected } = useWebSocket(null);
  const [selectedSuite, setSelectedSuite] = useState<TestSuite | null>(null);
  const [showSubmit, setShowSubmit] = useState(false);

  const suites = suitesData?.suites ?? [];
  const workers = workersData?.workers ?? [];
  const queueDepth = suitesData?.queue_depth ?? 0;

  const totalRunning = suites.filter(s => s.status === 'running').length;
  const totalPassed  = suites.reduce((a, s) => a + s.passed_tests, 0);
  const totalFailed  = suites.reduce((a, s) => a + s.failed_tests, 0);

  // Chart data
  const chartData = suites.slice(0, 10).reverse().map(s => ({
    name: s.name.slice(0, 16),
    passed: s.passed_tests,
    failed: s.failed_tests,
  }));

  const handleSubmit = async (name: string, testsJson: string) => {
    try {
      const tests = JSON.parse(testsJson);
      await fetch(`${API}/test-suites`, {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ name, tests }),
      });
      setShowSubmit(false);
    } catch (err) {
      alert('Error submitting suite: ' + err);
    }
  };

  return (
    <div style={s.app}>
      {/* Header */}
      <header style={s.header}>
        <span style={s.logo}>🔮 TestOracle</span>
        <div style={{ display: 'flex', alignItems: 'center', gap: 16 }}>
          <span style={{ fontSize: 12, color: '#94a3b8' }}>
            <span style={{ ...s.dot, background: connected ? '#34d399' : '#f87171' }} />
            {connected ? 'Live' : 'Connecting…'}
          </span>
          <button style={s.btn} onClick={() => setShowSubmit(true)}>+ Submit Suite</button>
        </div>
      </header>

      <main style={s.main}>
        {/* Stats row */}
        <div style={s.grid}>
          <StatCard title="Queue Depth" value={queueDepth} color="#a78bfa" />
          <StatCard title="Running Suites" value={totalRunning} color="#60a5fa" />
          <StatCard title="Tests Passed" value={totalPassed} color="#34d399" />
          <StatCard title="Tests Failed" value={totalFailed} color="#f87171" />
          <StatCard title="Active Workers" value={workers.filter(w => w.status !== 'offline').length} color="#fbbf24" />
        </div>

        <div style={s.row}>
          {/* Left: Chart + Test Suites table */}
          <div style={s.col}>
            {/* Chart */}
            {chartData.length > 0 && (
              <div style={{ ...s.section }}>
                <div style={s.sectionTitle}>Recent Suites</div>
                <div style={{ ...s.card, height: 200 }}>
                  <ResponsiveContainer width="100%" height="100%">
                    <BarChart data={chartData} margin={{ top: 8, right: 8, bottom: 8, left: -20 }}>
                      <XAxis dataKey="name" tick={{ fill: '#94a3b8', fontSize: 10 }} />
                      <YAxis tick={{ fill: '#94a3b8', fontSize: 10 }} />
                      <Tooltip contentStyle={{ background: '#1a1d27', border: '1px solid #2d3748', borderRadius: 8 }} />
                      <Bar dataKey="passed" name="Passed" fill="#34d399" radius={[4, 4, 0, 0]} />
                      <Bar dataKey="failed" name="Failed" fill="#f87171" radius={[4, 4, 0, 0]} />
                    </BarChart>
                  </ResponsiveContainer>
                </div>
              </div>
            )}

            {/* Test suites table */}
            <div style={s.section}>
              <div style={s.sectionTitle}>Test Suites</div>
              <div style={s.card}>
                {loading ? (
                  <p style={{ color: '#94a3b8', textAlign: 'center', padding: 20 }}>Loading…</p>
                ) : suites.length === 0 ? (
                  <p style={{ color: '#94a3b8', textAlign: 'center', padding: 20 }}>No suites yet. Submit one to get started.</p>
                ) : (
                  <table style={s.table}>
                    <thead>
                      <tr>
                        <th style={s.th}>ID</th>
                        <th style={s.th}>Name</th>
                        <th style={s.th}>Status</th>
                        <th style={s.th}>Progress</th>
                        <th style={s.th}>Results</th>
                        <th style={s.th}></th>
                      </tr>
                    </thead>
                    <tbody>
                      {suites.map(suite => (
                        <SuiteRow key={suite.id} suite={suite} onSelect={setSelectedSuite} />
                      ))}
                    </tbody>
                  </table>
                )}
              </div>
            </div>
          </div>

          {/* Right: Workers + Event feed */}
          <div style={{ width: 360, flexShrink: 0 }}>
            {/* Workers */}
            <div style={s.section}>
              <div style={s.sectionTitle}>Workers</div>
              <div style={s.card}>
                {workers.length === 0 ? (
                  <p style={{ color: '#94a3b8', fontSize: 13 }}>No workers connected</p>
                ) : (
                  <table style={s.table}>
                    <thead>
                      <tr>
                        <th style={s.th}>Host</th>
                        <th style={s.th}>Status</th>
                        <th style={s.th}>Running</th>
                      </tr>
                    </thead>
                    <tbody>
                      {workers.map(w => (
                        <tr key={w.id}>
                          <td style={s.td}>{w.hostname}</td>
                          <td style={s.td}><span style={s.badge(w.status)}>{w.status}</span></td>
                          <td style={s.td}>{w.running_tests}/{w.max_parallel}</td>
                        </tr>
                      ))}
                    </tbody>
                  </table>
                )}
              </div>
            </div>

            {/* Live event feed */}
            <div style={s.section}>
              <div style={s.sectionTitle}>Live Events</div>
              <div style={s.eventFeed}>
                {events.length === 0 && (
                  <span style={{ color: '#4a5568' }}>Waiting for events…</span>
                )}
                {events.map((evt, i) => <EventLine key={i} evt={evt} />)}
              </div>
            </div>

            {/* Selected suite detail */}
            {selectedSuite && (
              <div style={s.section}>
                <div style={{ ...s.sectionTitle, display: 'flex', justifyContent: 'space-between' }}>
                  <span>Suite Detail</span>
                  <button style={{ ...s.btn, background: 'transparent', color: '#94a3b8', padding: '2px 8px' }}
                    onClick={() => setSelectedSuite(null)}>✕</button>
                </div>
                <div style={s.card}>
                  <p style={{ fontSize: 13, color: '#94a3b8', marginBottom: 8 }}>{selectedSuite.name}</p>
                  <p><span style={s.badge(selectedSuite.status)}>{selectedSuite.status}</span></p>
                  <p style={{ marginTop: 12, fontSize: 13 }}>
                    ✅ {selectedSuite.passed_tests} passed &nbsp;
                    ❌ {selectedSuite.failed_tests} failed &nbsp;
                    / {selectedSuite.total_tests} total
                  </p>
                </div>
              </div>
            )}
          </div>
        </div>
      </main>

      {showSubmit && <SubmitModal onClose={() => setShowSubmit(false)} onSubmit={handleSubmit} />}
    </div>
  );
}
