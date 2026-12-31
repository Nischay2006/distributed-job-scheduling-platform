import React, { createContext, useContext, useEffect, useState } from 'react';
import { useAuth } from '../context/AuthContext';
import { disconnectRealtimeSocket, getRealtimeSocket } from '../realtime/socket';
import { JobUpdatedEvent } from '../types/api';

export type ConnectionState = 'connected' | 'reconnecting' | 'offline';

interface RealtimeContextValue {
  connectionState: ConnectionState;
  subscribeToJobUpdates: (listener: (event: JobUpdatedEvent) => void) => () => void;
  subscribeToReconnect: (listener: () => void) => () => void;
}

const RealtimeContext = createContext<RealtimeContextValue | undefined>(undefined);

export function RealtimeProvider({ children }: { children: React.ReactNode }) {
  const { token, user } = useAuth();
  const [connectionState, setConnectionState] = useState<ConnectionState>('offline');
  const [jobListeners] = useState(() => new Set<(event: JobUpdatedEvent) => void>());
  const [reconnectListeners] = useState(() => new Set<() => void>());

  useEffect(() => {
    if (!token || !user) {
      disconnectRealtimeSocket();
      setConnectionState('offline');
      return;
    }

    const sock = getRealtimeSocket();
    if (!sock) {
      setConnectionState('offline');
      return;
    }

    const handleConnect = () => {
      setConnectionState('connected');
      // Refetch authoritative state from PostgreSQL after initial connect / reconnect.
      for (const listener of reconnectListeners) {
        listener();
      }
    };

    const handleDisconnect = () => {
      setConnectionState('reconnecting');
    };

    const handleConnectError = () => {
      setConnectionState('offline');
    };

    const handleJobUpdated = (event: JobUpdatedEvent) => {
      for (const listener of jobListeners) {
        listener(event);
      }
    };

    sock.on('connect', handleConnect);
    sock.on('disconnect', handleDisconnect);
    sock.on('connect_error', handleConnectError);
    sock.on('job:updated', handleJobUpdated);

    if (sock.connected) {
      setConnectionState('connected');
    } else {
      sock.connect();
    }

    return () => {
      sock.off('connect', handleConnect);
      sock.off('disconnect', handleDisconnect);
      sock.off('connect_error', handleConnectError);
      sock.off('job:updated', handleJobUpdated);
    };
  }, [token, user, jobListeners, reconnectListeners]);

  const subscribeToJobUpdates = (listener: (event: JobUpdatedEvent) => void) => {
    jobListeners.add(listener);
    return () => {
      jobListeners.delete(listener);
    };
  };

  const subscribeToReconnect = (listener: () => void) => {
    reconnectListeners.add(listener);
    return () => {
      reconnectListeners.delete(listener);
    };
  };

  return (
    <RealtimeContext.Provider
      value={{ connectionState, subscribeToJobUpdates, subscribeToReconnect }}
    >
      {children}
    </RealtimeContext.Provider>
  );
}

export function useRealtime(): RealtimeContextValue {
  const ctx = useContext(RealtimeContext);
  if (!ctx) {
    throw new Error('useRealtime must be used inside RealtimeProvider');
  }
  return ctx;
}
