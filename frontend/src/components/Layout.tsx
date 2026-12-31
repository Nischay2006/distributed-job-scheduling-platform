import React from 'react';
import { Link, useNavigate } from 'react-router-dom';
import { useAuth } from '../context/AuthContext';
import { useRealtime } from '../context/RealtimeContext';

export function Layout({ children }: { children: React.ReactNode }) {
  const { user, logout } = useAuth();
  const { connectionState } = useRealtime();
  const navigate = useNavigate();

  const handleLogout = () => {
    logout();
    navigate('/login');
  };

  return (
    <div className="app-shell">
      <header className="topbar">
        <div className="topbar-inner">
          <Link to="/" className="brand">
            Job Scheduling Platform
          </Link>
          <nav className="nav-links">
            {user ? (
              <>
                <Link to="/">Dashboard</Link>
                <Link to="/jobs/new">Create Job</Link>
                <Link to="/dlq">DLQ</Link>
                <span
                  className={`badge ${
                    connectionState === 'connected'
                      ? 'badge-success'
                      : connectionState === 'reconnecting'
                        ? 'badge-warning'
                        : 'badge-neutral'
                  }`}
                >
                  {connectionState === 'connected'
                    ? 'Live'
                    : connectionState === 'reconnecting'
                      ? 'Reconnecting'
                      : 'Offline'}
                </span>
                <span className="user-pill">
                  {user.fullName} ({user.role})
                </span>
                <button type="button" className="btn btn-secondary" onClick={handleLogout}>
                  Sign out
                </button>
              </>
            ) : (
              <>
                <Link to="/login">Login</Link>
                <Link to="/register">Register</Link>
              </>
            )}
          </nav>
        </div>
      </header>
      <main className="container">{children}</main>
    </div>
  );
}
