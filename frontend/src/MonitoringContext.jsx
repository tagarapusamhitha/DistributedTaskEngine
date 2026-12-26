import { createContext, useCallback, useContext, useEffect, useRef, useState } from "react";
import { api, getPollingInterval } from "./api.js";

const MonitoringContext = createContext(null);
const endpointLoaders = {
  overview: api.overview,
  metrics: api.metrics,
  workers: api.workers,
  queues: api.queues,
  failures: api.failures,
};

export function MonitoringProvider({ children }) {
  const [data, setData] = useState({});
  const [errors, setErrors] = useState({});
  const [loading, setLoading] = useState(true);
  const [lastUpdated, setLastUpdated] = useState(null);
  const hasLoaded = useRef(false);
  const requestId = useRef(0);
  const controller = useRef(null);

  const refresh = useCallback(async () => {
    controller.current?.abort();
    const currentId = ++requestId.current;
    const currentController = new AbortController();
    controller.current = currentController;
    setLoading(!hasLoaded.current);
    const results = await Promise.all(
      Object.entries(endpointLoaders).map(async ([key, load]) => {
        try {
          return [key, { data: await load({ signal: currentController.signal }), error: null }];
        } catch (error) {
          if (error?.name === "AbortError") return [key, { aborted: true }];
          return [key, { error }];
        }
      }),
    );
    if (requestId.current !== currentId || currentController.signal.aborted) return;
    const nextData = {};
    const nextErrors = {};
    for (const [key, result] of results) {
      if (result.aborted) continue;
      if (result.error) nextErrors[key] = result.error;
      else nextData[key] = result.data;
    }
    setData((current) => ({ ...current, ...nextData }));
    setErrors(nextErrors);
    setLastUpdated(new Date());
    hasLoaded.current = true;
    setLoading(false);
  }, []);

  useEffect(() => {
    refresh();
    const timer = window.setInterval(refresh, getPollingInterval());
    return () => {
      window.clearInterval(timer);
      controller.current?.abort();
    };
  }, [refresh]);

  return (
    <MonitoringContext.Provider value={{ data, errors, loading, lastUpdated, refresh }}>
      {children}
    </MonitoringContext.Provider>
  );
}

export function useMonitoring() {
  const context = useContext(MonitoringContext);
  if (!context) throw new Error("useMonitoring must be used within MonitoringProvider");
  return context;
}
