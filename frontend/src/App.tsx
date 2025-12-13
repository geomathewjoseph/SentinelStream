import { useEffect, useState } from 'react';
import axios from 'axios';
import {
  Activity,
  AlertCircle,
  AlertTriangle,
  CheckCircle,
  LayoutDashboard,
  Server,
  Shield,
  Terminal,
  Clock,
  Search,
  Sun,
  Moon,
  Bell
} from 'lucide-react';
import { LineChart, Line, XAxis, YAxis, CartesianGrid, Tooltip, ResponsiveContainer } from 'recharts';
import './App.css';

interface Incident {
  incidentId: string;
  title: string;
  severity: 'LOW' | 'MEDIUM' | 'HIGH' | 'CRITICAL';
  status: string;
  affectedService: string;
  description: string;
  detectedAt: string;
}

function App() {
  const [incidents, setIncidents] = useState<Incident[]>([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState<string | null>(null);
  const [searchTerm, setSearchTerm] = useState('');
  const [metrics, setMetrics] = useState({ cpuUsage: 0, memoryUsage: 0, storageUsage: 0 });
  const [activity, setActivity] = useState<{ description: string; time: string; severity: string }[]>([]);
  const [currentView, setCurrentView] = useState<'dashboard' | 'services' | 'logs'>('dashboard');
  const [theme, setTheme] = useState<'dark' | 'light'>('dark');
  const [metricsHistory, setMetricsHistory] = useState<{ time: string; cpu: number; memory: number }[]>([]);
  const [notificationsEnabled, setNotificationsEnabled] = useState(false);
  const [prevIncidentCount, setPrevIncidentCount] = useState(0);

  const fetchData = async () => {
    try {
      const [incidentsRes, healthRes, activityRes] = await Promise.all([
        axios.get('/api/incidents'),
        axios.get('/api/metrics/health'),
        axios.get('/api/metrics/activity')
      ]);

      const newIncidents = incidentsRes.data.content;
      setIncidents(newIncidents);
      setMetrics(healthRes.data);
      setActivity(activityRes.data);
      setError(null);

      // Track metrics history for charts
      const now = new Date().toLocaleTimeString();
      setMetricsHistory(prev => {
        const updated = [...prev, { time: now, cpu: healthRes.data.cpuUsage, memory: healthRes.data.memoryUsage }];
        return updated.slice(-20); // Keep last 20 data points
      });

      // Browser notification for new critical incidents
      if (notificationsEnabled && newIncidents.length > prevIncidentCount) {
        const criticalNew = newIncidents.filter((i: Incident) => i.severity === 'CRITICAL');
        if (criticalNew.length > 0 && 'Notification' in window && Notification.permission === 'granted') {
          new Notification('🚨 Critical Incident!', { body: criticalNew[0].title });
        }
      }
      setPrevIncidentCount(newIncidents.length);
    } catch (err) {
      console.error('Failed to fetch data:', err);
    } finally {
      setLoading(false);
    }
  };

  useEffect(() => {
    fetchData();
    const interval = setInterval(fetchData, 2000); // 2 second polling for real-time feel
    return () => clearInterval(interval);
  }, []);

  // Apply theme class to body
  useEffect(() => {
    document.body.className = theme === 'light' ? 'light' : '';
  }, [theme]);

  const getSeverityIcon = (severity: string) => {
    switch (severity) {
      case 'CRITICAL': return <AlertCircle className="icon-critical" />;
      case 'HIGH': return <AlertTriangle className="icon-high" />;
      case 'MEDIUM': return <Activity className="icon-medium" />;
      case 'LOW': return <CheckCircle className="icon-low" />;
      default: return <Activity />;
    }
  };

  const getSeverityClass = (severity: string) => `severity-${severity.toLowerCase()}`;

  const filteredIncidents = incidents.filter(inc =>
    inc.title.toLowerCase().includes(searchTerm.toLowerCase()) ||
    inc.affectedService.toLowerCase().includes(searchTerm.toLowerCase()) ||
    inc.incidentId.toLowerCase().includes(searchTerm.toLowerCase())
  );

  const stats = {
    total: incidents.length,
    critical: incidents.filter(i => i.severity === 'CRITICAL').length,
    high: incidents.filter(i => i.severity === 'HIGH').length,
    active: incidents.filter(i => i.status === 'ACTIVE').length
  };

  const ServicesView = () => {
    // Extract unique services from incidents (real data instead of hardcoded)
    const services = [...new Set(incidents.map(i => i.affectedService))].filter(Boolean);
    const defaultServices = services.length > 0 ? services : ['No services found'];

    return (
      <div className="dashboard-content">
        <div className="dashboard-main">
          <h2 className="section-title">Service Status</h2>
          <div className="services-grid">
            {defaultServices.map(service => {
              const activeIncidents = incidents.filter(i => i.affectedService === service && i.status === 'ACTIVE');
              const status = activeIncidents.length > 0 ? 'CRITICAL' : 'HEALTHY';
              const incidentCount = incidents.filter(i => i.affectedService === service).length;
              const activeCount = activeIncidents.length;

              return (
                <div key={service} className={`service-card ${status.toLowerCase()}`}>
                  <div className="service-header">
                    <Server size={24} />
                    <h3>{service}</h3>
                  </div>
                  <div className="service-body">
                    <div className="service-metric">
                      <span>Status</span>
                      <span className={`status-badge ${status.toLowerCase()}`}>{status}</span>
                    </div>
                    <div className="service-metric">
                      <span>Active Incidents</span>
                      <span>{activeCount}</span>
                    </div>
                    <div className="service-metric">
                      <span>Total Incidents</span>
                      <span>{incidentCount}</span>
                    </div>
                  </div>
                </div>
              );
            })}
          </div>
        </div>
        <aside className="right-panel">
          <h2 className="section-title">Service Metrics</h2>
          <div className="panel-card">
            <h3>Overall Health</h3>
            <div className="health-metric">
              <div className="metric-header">
                <span>Services Online</span>
                <span className="metric-val">{services.length - incidents.filter(i => i.status === 'ACTIVE').map(i => i.affectedService).filter((v, i, a) => a.indexOf(v) === i).length}/{services.length}</span>
              </div>
              <div className="progress-bar"><div className="fill" style={{ width: `${((services.length - incidents.filter(i => i.status === 'ACTIVE').map(i => i.affectedService).filter((v, i, a) => a.indexOf(v) === i).length) / services.length) * 100}%` }}></div></div>
            </div>
          </div>
        </aside>
      </div>
    );
  };

  const LogsView = () => {
    const [logFilter, setLogFilter] = useState('');

    const filteredLogs = activity.filter(log =>
      log.description.toLowerCase().includes(logFilter.toLowerCase()) ||
      log.severity.toLowerCase().includes(logFilter.toLowerCase())
    );

    return (
      <div className="dashboard-content">
        <div className="dashboard-main">
          <div className="logs-header">
            <h2 className="section-title">System Logs</h2>
            <div className="search-bar small">
              <Search size={16} className="search-icon" />
              <input
                type="text"
                placeholder="Filter logs..."
                value={logFilter}
                onChange={(e) => setLogFilter(e.target.value)}
              />
            </div>
          </div>
          <div className="logs-container">
            {filteredLogs.length === 0 ? (
              <div className="empty-state">
                <Terminal size={48} />
                <p>No logs found matching your filter.</p>
              </div>
            ) : (
              filteredLogs.map((log, idx) => (
                <div key={idx} className="log-entry">
                  <span className="log-time">{new Date(log.time).toLocaleTimeString()}</span>
                  <span className={`log-severity ${log.severity.toLowerCase()}`}>{log.severity}</span>
                  <span className="log-message">{log.description}</span>
                </div>
              ))
            )}
          </div>
        </div>
      </div>
    );
  };

  return (
    <div className="app-container">
      {/* Sidebar */}
      <aside className="sidebar">
        <div className="brand">
          <Shield className="brand-icon" size={32} />
          <h2>Sentinel<span className="brand-highlight">Stream</span></h2>
        </div>
        <nav className="nav-menu">
          <button onClick={() => setCurrentView('dashboard')} className={`nav-item ${currentView === 'dashboard' ? 'active' : ''}`}>
            <LayoutDashboard size={20} />
            <span>Dashboard</span>
          </button>
          <button onClick={() => setCurrentView('services')} className={`nav-item ${currentView === 'services' ? 'active' : ''}`}>
            <Server size={20} />
            <span>Services</span>
          </button>
          <button onClick={() => setCurrentView('logs')} className={`nav-item ${currentView === 'logs' ? 'active' : ''}`}>
            <Terminal size={20} />
            <span>Logs</span>
          </button>
        </nav>
        <div className="sidebar-footer">
          <div className="status-indicator online">
            <span className="dot"></span> System Online
          </div>
        </div>
      </aside>

      {/* Main Content */}
      <main className="main-content">
        <header className="top-bar">
          <div className="search-bar">
            <Search size={18} className="search-icon" />
            <input
              type="text"
              placeholder="Search incidents, services..."
              value={searchTerm}
              onChange={(e) => setSearchTerm(e.target.value)}
            />
          </div>
          <div className="header-actions">
            <button
              className={`icon-btn ${notificationsEnabled ? 'active' : ''}`}
              onClick={() => {
                if ('Notification' in window) {
                  Notification.requestPermission().then(perm => {
                    setNotificationsEnabled(perm === 'granted');
                  });
                }
              }}
              title="Toggle Notifications"
            >
              <Bell size={20} />
            </button>
            <button
              className="icon-btn"
              onClick={() => setTheme(t => t === 'dark' ? 'light' : 'dark')}
              title="Toggle Theme"
            >
              {theme === 'dark' ? <Sun size={20} /> : <Moon size={20} />}
            </button>
            <div className="user-profile">
              <div className="avatar">A</div>
              <span>Admin User</span>
            </div>
          </div>
        </header>

        {currentView === 'dashboard' && (
          <div className="dashboard-content">
            <div className="dashboard-main">
              {/* Stats Row */}
              <div className="stats-grid">
                <div className="stat-card">
                  <div className="stat-content">
                    <div className="stat-label">Total Incidents</div>
                    <div className="stat-value">{stats.total}</div>
                  </div>
                  <Activity className="stat-icon" />
                </div>
                <div className="stat-card critical">
                  <div className="stat-content">
                    <div className="stat-label">Critical Alerts</div>
                    <div className="stat-value">{stats.critical}</div>
                  </div>
                  <AlertCircle className="stat-icon" />
                </div>
                <div className="stat-card high">
                  <div className="stat-content">
                    <div className="stat-label">High Severity</div>
                    <div className="stat-value">{stats.high}</div>
                  </div>
                  <AlertTriangle className="stat-icon" />
                </div>
                <div className="stat-card active-stat">
                  <div className="stat-content">
                    <div className="stat-label">Active Status</div>
                    <div className="stat-value">{stats.active}</div>
                  </div>
                  <Clock className="stat-icon" />
                </div>
              </div>

              <div className="main-feed">
                <h2 className="section-title">Live Incidents Feed</h2>

                {loading && <div className="loading-state"><Activity className="spin" /> Loading live data...</div>}
                {error && <div className="error-state"><AlertCircle /> {error}</div>}

                {!loading && !error && (
                  <div className="incidents-grid">
                    {filteredIncidents.length === 0 ? (
                      <div className="empty-state">
                        <CheckCircle size={48} />
                        <h3>All Systems Operational</h3>
                        <p>No active incidents matching your criteria.</p>
                      </div>
                    ) : (
                      filteredIncidents.map((incident) => (
                        <div key={incident.incidentId} className={`incident-card ${getSeverityClass(incident.severity)}`}>
                          <div className="card-header">
                            <div className="header-left">
                              {getSeverityIcon(incident.severity)}
                              <span className="incident-id">{incident.incidentId}</span>
                            </div>
                            <span className="timestamp">
                              <Clock size={14} />
                              {new Date(incident.detectedAt).toLocaleTimeString()}
                            </span>
                          </div>

                          <h3 className="incident-title">{incident.title}</h3>

                          <div className="incident-meta">
                            <div className="meta-item">
                              <Server size={14} />
                              <span>{incident.affectedService}</span>
                            </div>
                            <div className={`status-badge ${incident.status.toLowerCase()}`}>
                              {incident.status}
                            </div>
                          </div>

                          <p className="incident-desc">{incident.description}</p>
                          <div className="incident-actions">
                            <button
                              className="action-btn"
                              onClick={async (e) => {
                                e.stopPropagation();
                                try {
                                  await axios.put(`/api/incidents/${incident.incidentId}/status`, { status: 'ACKNOWLEDGED' });
                                  fetchData(); // Refresh data
                                } catch (err) {
                                  console.error('Failed to acknowledge:', err);
                                }
                              }}
                            >
                              Acknowledge
                            </button>
                            <button
                              className="action-btn secondary"
                              onClick={(e) => {
                                e.stopPropagation();
                                window.open(`/api/incidents/${incident.incidentId}`, '_blank');
                              }}
                            >
                              View Details
                            </button>
                          </div>
                        </div>
                      ))
                    )}
                  </div>
                )}
              </div>

              <footer className="dashboard-footer">
                <p>SentinelStream Monitoring System &copy; 2025</p>
                <div className="footer-links">
                  <a href="https://github.com/geomathewjoseph" target="_blank" rel="noopener noreferrer">GitHub</a>
                  <a href="http://localhost:8090/actuator/health" target="_blank" rel="noopener noreferrer">API Status</a>
                </div>
              </footer>
            </div>

            <aside className="right-panel">
              <h2 className="section-title">System Status</h2>
              <div className="panel-card">
                <h3>System Health</h3>
                <div className="health-metric">
                  <div className="metric-header">
                    <span>CPU Usage</span>
                    <span className="metric-val">{metrics.cpuUsage.toFixed(1)}%</span>
                  </div>
                  <div className="progress-bar"><div className="fill" style={{ width: `${metrics.cpuUsage}%` }}></div></div>
                </div>
                <div className="health-metric">
                  <div className="metric-header">
                    <span>Memory</span>
                    <span className="metric-val">{metrics.memoryUsage.toFixed(1)}%</span>
                  </div>
                  <div className="progress-bar"><div className="fill warning" style={{ width: `${metrics.memoryUsage}%` }}></div></div>
                </div>
                <div className="health-metric">
                  <div className="metric-header">
                    <span>Storage</span>
                    <span className="metric-val">{metrics.storageUsage.toFixed(1)}%</span>
                  </div>
                  <div className="progress-bar"><div className="fill" style={{ width: `${metrics.storageUsage}%` }}></div></div>
                </div>
                {metricsHistory.length > 1 && (
                  <div className="metrics-chart">
                    <h4>Trend (Last 20 samples)</h4>
                    <ResponsiveContainer width="100%" height={120}>
                      <LineChart data={metricsHistory}>
                        <CartesianGrid strokeDasharray="3 3" stroke="#333" />
                        <XAxis dataKey="time" tick={{ fontSize: 10, fill: '#888' }} />
                        <YAxis domain={[0, 100]} tick={{ fontSize: 10, fill: '#888' }} />
                        <Tooltip />
                        <Line type="monotone" dataKey="cpu" stroke="#22d3ee" strokeWidth={2} dot={false} name="CPU" />
                        <Line type="monotone" dataKey="memory" stroke="#f97316" strokeWidth={2} dot={false} name="Memory" />
                      </LineChart>
                    </ResponsiveContainer>
                  </div>
                )}
              </div>

              <div className="panel-card">
                <h3>Service Overview</h3>
                <div className="service-list">
                  {[...new Set(incidents.map(i => i.affectedService))].filter(Boolean).map(service => {
                    const hasIncident = incidents.some(i => i.affectedService === service && i.status === 'ACTIVE');
                    return (
                      <div key={service} className="service-item">
                        <div className="service-name">
                          <Server size={14} />
                          <span>{service}</span>
                        </div>
                        <span className={`service-status ${hasIncident ? 'critical' : 'healthy'}`}>
                          {hasIncident ? 'Critical' : 'Healthy'}
                        </span>
                      </div>
                    );
                  })}
                  {incidents.length === 0 && <div className="service-item"><p>No services detected</p></div>}
                </div>
              </div>

              <div className="panel-card">
                <h3>Recent Activity</h3>
                <div className="activity-list">
                  {activity.length === 0 ? (
                    <div className="activity-item"><p>No recent activity</p></div>
                  ) : (
                    activity.map((item, idx) => (
                      <div key={idx} className="activity-item">
                        <div className={`dot ${item.severity === 'CRITICAL' || item.severity === 'HIGH' ? 'warning' : ''}`}></div>
                        <div>
                          <p>{item.description}</p>
                          <span className="time">{new Date(item.time).toLocaleTimeString()}</span>
                        </div>
                      </div>
                    ))
                  )}
                </div>
              </div>

              <div className="panel-card info-card">
                <h3>System Info</h3>
                <div className="info-row">
                  <span>Environment</span>
                  <span className="info-val">Production</span>
                </div>
                <div className="info-row">
                  <span>Region</span>
                  <span className="info-val">us-east-1</span>
                </div>
                <div className="info-row">
                  <span>Version</span>
                  <span className="info-val">v1.2.0</span>
                </div>
              </div>
            </aside>
          </div>
        )}

        {currentView === 'services' && <ServicesView />}
        {currentView === 'logs' && <LogsView />}
      </main>
    </div>
  );
}

export default App;
