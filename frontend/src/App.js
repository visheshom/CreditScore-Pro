import React, { useState, useEffect } from 'react';
import axios from 'axios';
import {
  LineChart, Line, XAxis, YAxis, CartesianGrid,
  Tooltip, ResponsiveContainer, PieChart, Pie, Cell, Legend
} from 'recharts';

const API = 'http://localhost:8000';

const TIER_COLOR = {
  LOW:       { bg: '#E1F5EE', text: '#0F6E56', bar: '#1D9E75' },
  MEDIUM:    { bg: '#FAEEDA', text: '#854F0B', bar: '#EF9F27' },
  HIGH:      { bg: '#FCEBEB', text: '#A32D2D', bar: '#E24B4A' },
  VERY_HIGH: { bg: '#F4C0D1', text: '#72243E', bar: '#D4537E' },
};

const PIE_COLORS = ['#1D9E75', '#EF9F27', '#E24B4A', '#D4537E'];

function StatCard({ label, value, color }) {
  return (
    <div style={{
      background: '#fff', borderRadius: 10, border: '0.5px solid #e5e5e5',
      padding: '14px 18px', flex: 1
    }}>
      <div style={{ fontSize: 12, color: '#888', marginBottom: 6 }}>{label}</div>
      <div style={{ fontSize: 26, fontWeight: 600, color: color || '#111' }}>{value}</div>
    </div>
  );
}

function ScoreBar({ score, tier }) {
  const pct = ((score - 300) / 550 * 100).toFixed(1);
  const color = TIER_COLOR[tier]?.bar || '#888';
  return (
    <div style={{ display: 'flex', alignItems: 'center', gap: 8 }}>
      <div style={{
        height: 6, width: 100, background: '#f0f0f0',
        borderRadius: 3, overflow: 'hidden'
      }}>
        <div style={{ height: 6, width: `${pct}%`, background: color, borderRadius: 3 }} />
      </div>
      <span style={{ fontSize: 12, color: '#888' }}>{score}</span>
    </div>
  );
}

function TierBadge({ tier }) {
  const c = TIER_COLOR[tier] || { bg: '#f0f0f0', text: '#888' };
  return (
    <span style={{
      background: c.bg, color: c.text,
      fontSize: 11, fontWeight: 600,
      padding: '3px 10px', borderRadius: 4
    }}>{tier}</span>
  );
}

function Initials({ name }) {
  const initials = name.split(' ').map(n => n[0]).join('').toUpperCase();
  return (
    <div style={{
      width: 36, height: 36, borderRadius: '50%',
      background: '#E6F1FB', color: '#185FA5',
      display: 'flex', alignItems: 'center', justifyContent: 'center',
      fontSize: 12, fontWeight: 600, flexShrink: 0
    }}>{initials}</div>
  );
}

function CustomerRow({ customer, onClick, selected }) {
  return (
    <tr
      onClick={() => onClick(customer)}
      style={{
        borderBottom: '0.5px solid #f0f0f0', cursor: 'pointer',
        background: selected ? '#f5f9ff' : 'transparent'
      }}
    >
      <td style={{ padding: '12px 8px' }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <Initials name={customer.name} />
          <div>
            <div style={{ fontWeight: 500, fontSize: 13, color: '#111' }}>{customer.name}</div>
            <div style={{ fontSize: 11, color: '#888' }}>{customer.customer_id}</div>
          </div>
        </div>
      </td>
      <td style={{ padding: '12px 8px', fontSize: 13, color: '#555' }}>{customer.age}</td>
      <td style={{ padding: '12px 8px' }}>
        {customer.score
          ? <ScoreBar score={customer.score} tier={customer.risk_tier} />
          : <span style={{ color: '#bbb', fontSize: 12 }}>No score yet</span>}
      </td>
      <td style={{ padding: '12px 8px' }}>
        {customer.risk_tier ? <TierBadge tier={customer.risk_tier} /> : '—'}
      </td>
      <td style={{ padding: '12px 8px', fontSize: 11, color: '#aaa' }}>
        {customer.scored_at
          ? new Date(customer.scored_at).toLocaleTimeString()
          : '—'}
      </td>
    </tr>
  );
}

function HistoryPanel({ customer, onClose }) {
  const [history, setHistory] = useState([]);
  const [loading, setLoading] = useState(true);

  useEffect(() => {
    axios.get(`${API}/customers/${customer.customer_id}/history`)
      .then(r => {
        const data = r.data.map(h => ({
          ...h,
          time: new Date(h.scored_at).toLocaleTimeString(),
          score: parseFloat(h.score.toFixed(1))
        })).reverse();
        setHistory(data);
      })
      .finally(() => setLoading(false));
  }, [customer.customer_id]);

  return (
    <div style={{
      background: '#fff', borderRadius: 12, border: '0.5px solid #e5e5e5',
      padding: 20, marginTop: 16
    }}>
      <div style={{ display: 'flex', justifyContent: 'space-between', marginBottom: 16 }}>
        <div>
          <div style={{ fontWeight: 600, fontSize: 15 }}>{customer.name}</div>
          <div style={{ fontSize: 12, color: '#888' }}>Score history</div>
        </div>
        <button onClick={onClose} style={{
          background: 'none', border: 'none', fontSize: 18,
          cursor: 'pointer', color: '#888'
        }}>✕</button>
      </div>

      {loading ? (
        <div style={{ textAlign: 'center', color: '#aaa', padding: 40 }}>Loading...</div>
      ) : (
        <ResponsiveContainer width="100%" height={200}>
          <LineChart data={history}>
            <CartesianGrid strokeDasharray="3 3" stroke="#f5f5f5" />
            <XAxis dataKey="time" tick={{ fontSize: 10 }} interval="preserveStartEnd" />
            <YAxis domain={[300, 850]} tick={{ fontSize: 10 }} />
            <Tooltip formatter={(v) => [v, 'Score']} />
            <Line
              type="monotone" dataKey="score"
              stroke="#185FA5" strokeWidth={2}
              dot={false} activeDot={{ r: 4 }}
            />
          </LineChart>
        </ResponsiveContainer>
      )}

      <div style={{
        display: 'grid', gridTemplateColumns: '1fr 1fr 1fr',
        gap: 10, marginTop: 16
      }}>
        <div style={{ background: '#f8f8f8', borderRadius: 8, padding: '10px 14px' }}>
          <div style={{ fontSize: 11, color: '#888' }}>Current score</div>
          <div style={{ fontWeight: 600, fontSize: 18 }}>{customer.score?.toFixed(1)}</div>
        </div>
        <div style={{ background: '#f8f8f8', borderRadius: 8, padding: '10px 14px' }}>
          <div style={{ fontSize: 11, color: '#888' }}>Risk tier</div>
          <div style={{ marginTop: 4 }}><TierBadge tier={customer.risk_tier} /></div>
        </div>
        <div style={{ background: '#f8f8f8', borderRadius: 8, padding: '10px 14px' }}>
          <div style={{ fontSize: 11, color: '#888' }}>History points</div>
          <div style={{ fontWeight: 600, fontSize: 18 }}>{history.length}</div>
        </div>
      </div>
    </div>
  );
}

export default function App() {
  const [customers, setCustomers]     = useState([]);
  const [stats, setStats]             = useState(null);
  const [selected, setSelected]       = useState(null);
  const [loading, setLoading]         = useState(true);
  const [lastRefresh, setLastRefresh] = useState(null);
  const [error, setError]             = useState(null);

  const fetchData = () => {
    setError(null);
    Promise.all([
      axios.get(`${API}/customers`),
      axios.get(`${API}/stats`)
    ])
      .then(([c, s]) => {
        setCustomers(c.data);
        setStats(s.data);
        setLastRefresh(new Date().toLocaleTimeString());
      })
      .catch(() => setError('Cannot reach API — is the backend running?'))
      .finally(() => setLoading(false));
  };

  useEffect(() => {
    fetchData();
    const interval = setInterval(fetchData, 30000);
    return () => clearInterval(interval);
  }, []);

  const pieData = stats ? [
    { name: 'Low',       value: stats.low_risk },
    { name: 'Medium',    value: stats.medium_risk },
    { name: 'High',      value: stats.high_risk },
    { name: 'Very High', value: stats.very_high_risk },
  ].filter(d => d.value > 0) : [];

  return (
    <div style={{ minHeight: '100vh', background: '#f7f8fa', fontFamily: 'Inter, sans-serif' }}>

      {/* Navbar */}
      <div style={{
        background: '#fff', borderBottom: '0.5px solid #e5e5e5',
        padding: '14px 32px', display: 'flex',
        alignItems: 'center', justifyContent: 'space-between'
      }}>
        <div style={{ display: 'flex', alignItems: 'center', gap: 10 }}>
          <div style={{
            width: 30, height: 30, background: '#185FA5',
            borderRadius: 7, display: 'flex', alignItems: 'center',
            justifyContent: 'center'
          }}>
            <span style={{ color: '#fff', fontWeight: 700, fontSize: 14 }}>C</span>
          </div>
          <span style={{ fontWeight: 600, fontSize: 16 }}>CreditScore Pro</span>
        </div>
        <div style={{ display: 'flex', alignItems: 'center', gap: 16 }}>
          {lastRefresh && (
            <span style={{ fontSize: 12, color: '#aaa' }}>
              Last updated: {lastRefresh}
            </span>
          )}
          <div style={{ display: 'flex', alignItems: 'center', gap: 6 }}>
            <div style={{ width: 8, height: 8, borderRadius: '50%', background: '#1D9E75' }} />
            <span style={{ fontSize: 12, color: '#555' }}>Pipeline live</span>
          </div>
          <button
            onClick={fetchData}
            style={{
              fontSize: 12, padding: '6px 14px', borderRadius: 7,
              border: '0.5px solid #ddd', background: '#fff',
              cursor: 'pointer', fontWeight: 500
            }}
          >
            ↻ Refresh
          </button>
        </div>
      </div>

      <div style={{ padding: '24px 32px', maxWidth: 1100, margin: '0 auto' }}>

        {error && (
          <div style={{
            background: '#FCEBEB', border: '0.5px solid #F09595',
            borderRadius: 8, padding: '12px 16px',
            color: '#A32D2D', fontSize: 13, marginBottom: 20
          }}>{error}</div>
        )}

        {/* Stat cards */}
        {stats && (
          <div style={{ display: 'flex', gap: 12, marginBottom: 24 }}>
            <StatCard label="Total customers"   value={stats.total_customers} />
            <StatCard label="Avg credit score"  value={stats.avg_score} color="#185FA5" />
            <StatCard label="High risk"         value={stats.high_risk + stats.very_high_risk} color="#A32D2D" />
            <StatCard label="Total transactions" value={stats.total_transactions?.toLocaleString()} />
          </div>
        )}

        <div style={{ display: 'grid', gridTemplateColumns: '1fr 280px', gap: 20, marginBottom: 20 }}>

          {/* Customer table */}
          <div style={{
            background: '#fff', borderRadius: 12,
            border: '0.5px solid #e5e5e5', padding: 20
          }}>
            <div style={{ fontWeight: 600, fontSize: 15, marginBottom: 16 }}>
              Customer scores
              <span style={{
                fontSize: 11, color: '#888', fontWeight: 400,
                marginLeft: 8
              }}>click a row to view history</span>
            </div>
            {loading ? (
              <div style={{ textAlign: 'center', color: '#aaa', padding: 40 }}>
                Loading...
              </div>
            ) : (
              <table style={{ width: '100%', borderCollapse: 'collapse' }}>
                <thead>
                  <tr style={{ borderBottom: '0.5px solid #f0f0f0' }}>
                    {['Customer', 'Age', 'Score', 'Risk tier', 'Updated'].map(h => (
                      <th key={h} style={{
                        textAlign: 'left', padding: '8px 8px',
                        fontSize: 11, color: '#aaa', fontWeight: 500
                      }}>{h}</th>
                    ))}
                  </tr>
                </thead>
                <tbody>
                  {customers.map(c => (
                    <CustomerRow
                      key={c.customer_id}
                      customer={c}
                      onClick={setSelected}
                      selected={selected?.customer_id === c.customer_id}
                    />
                  ))}
                </tbody>
              </table>
            )}
          </div>

          {/* Pie chart */}
          <div style={{
            background: '#fff', borderRadius: 12,
            border: '0.5px solid #e5e5e5', padding: 20
          }}>
            <div style={{ fontWeight: 600, fontSize: 15, marginBottom: 8 }}>Risk distribution</div>
            {pieData.length > 0 ? (
              <PieChart width={240} height={240}>
                <Pie
                  data={pieData} cx={120} cy={110}
                  innerRadius={60} outerRadius={90}
                  paddingAngle={3} dataKey="value"
                >
                  {pieData.map((_, i) => (
                    <Cell key={i} fill={PIE_COLORS[i % PIE_COLORS.length]} />
                  ))}
                </Pie>
                <Tooltip />
                <Legend iconSize={10} wrapperStyle={{ fontSize: 12 }} />
              </PieChart>
            ) : (
              <div style={{ color: '#aaa', fontSize: 13, padding: 20 }}>No data yet</div>
            )}
          </div>
        </div>

        {/* History panel */}
        {selected && (
          <HistoryPanel
            customer={selected}
            onClose={() => setSelected(null)}
          />
        )}
      </div>
    </div>
  );
}