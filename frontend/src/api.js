const configuredBaseUrl = import.meta.env.VITE_API_BASE_URL?.trim() ?? "";
const API_BASE_URL = configuredBaseUrl.replace(/\/+$/, "");

export class ApiError extends Error {
  constructor(message, status = 0, detail = null) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.detail = detail;
  }
}

async function request(path, options = {}) {
  let response;
  try {
    response = await fetch(`${API_BASE_URL}${path}`, {
      ...options,
      headers: {
        Accept: "application/json",
        ...(options.body ? { "Content-Type": "application/json" } : {}),
        ...options.headers,
      },
    });
  } catch (error) {
    if (error?.name === "AbortError") throw error;
    throw new ApiError(
      "Unable to reach the backend. Check that the API is running and the URL is correct.",
    );
  }

  if (!response.ok) {
    let detail = null;
    try {
      const body = await response.json();
      detail = body?.detail ?? body;
    } catch {
      detail = null;
    }
    const message =
      typeof detail === "string"
        ? detail
        : response.status === 404
          ? "The requested record was not found."
          : response.status === 409
            ? "This action is not available in the record's current state."
            : `The backend returned an error (${response.status}).`;
    throw new ApiError(message, response.status, detail);
  }

  if (response.status === 204) return null;
  return response.json();
}

export const api = {
  overview: (options) => request("/monitoring/overview", options),
  metrics: (options) => request("/monitoring/metrics", options),
  workers: (options) => request("/monitoring/workers", options),
  queues: (options) => request("/monitoring/queues", options),
  failures: (options) => request("/monitoring/failures", options),
  tasks: (options) => request("/tasks", options),
  task: (taskId, options) =>
    request(`/tasks/${encodeURIComponent(taskId)}`, options),
  createTask: (payload, idempotencyKey, options = {}) =>
    request("/tasks", {
      ...options,
      method: "POST",
      body: JSON.stringify(payload),
      headers: idempotencyKey
        ? { ...options.headers, "Idempotency-Key": idempotencyKey }
        : options.headers,
    }),
  cancelTask: (taskId, options) =>
    request(`/tasks/${encodeURIComponent(taskId)}/cancel`, {
      ...options,
      method: "POST",
    }),
  deadLetters: (options) => request("/dead-letter-tasks", options),
  deadLetter: (taskId, options) =>
    request(`/dead-letter-tasks/${encodeURIComponent(taskId)}`, options),
  retryDeadLetter: (taskId, options) =>
    request(`/dead-letter-tasks/${encodeURIComponent(taskId)}/retry`, {
      ...options,
      method: "POST",
    }),
};

export function getPollingInterval() {
  const parsed = Number(import.meta.env.VITE_MONITORING_POLL_INTERVAL_MS);
  return Number.isFinite(parsed) && parsed >= 1000 ? parsed : 15000;
}
