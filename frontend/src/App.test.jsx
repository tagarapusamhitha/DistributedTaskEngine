import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { cleanup, render, screen, waitFor, within } from "@testing-library/react";
import userEvent from "@testing-library/user-event";
import App from "./App.jsx";

const initialTasks = [
  { task_id: "t-pending", name: "Pending report", description: "Nightly", status: "pending", priority: "high", retry_count: 0, max_retries: 3, scheduled_at: null, created_at: "2026-04-04T10:00:00Z", updated_at: "2026-04-04T10:00:00Z", last_error: null },
  { task_id: "t-done", name: "Completed export", description: null, status: "completed", priority: "low", retry_count: 1, max_retries: 3, scheduled_at: null, created_at: "2026-04-03T10:00:00Z", updated_at: "2026-04-03T10:05:00Z", last_error: null },
];
let taskRecords;
let dlqRecords;

const response = (body, status = 200) => ({
  ok: status >= 200 && status < 300,
  status,
  json: async () => body,
});

function mockBackend() {
  return vi.fn(async (url, options = {}) => {
    const path = new URL(url, "http://localhost").pathname;
    if (path === "/monitoring/overview") return response({
      generated_at: "2026-04-04T10:10:00Z", application_status: "healthy", database_status: "available", redis_status: "available",
      workers: { total: 1, active: 1, idle: 0, offline: 0 },
      tasks: { total_created: 2, retained_total: 2, pending: 1, in_progress: 0, completed: 1, failed: 0, cancelled: 0 },
      executions: { total_successful_executions: 1, total_failed_executions: 0, average_execution_duration_ms: 20, maximum_execution_duration_ms: 20, task_success_rate: 1, task_failure_rate: 0 },
      retries: { total_retry_attempts: 1, tasks_awaiting_retries: 0, retry_exhaustion_count: 0, active_dlq_records: 0, resolved_dlq_records: 0, manual_dlq_redrive_count: 0, most_recent_failure_at: null, common_failure_categories: [] },
      queues: { status: "healthy", redis_status: "available", database_status: "available", depths: { high: 1, medium: 0, low: 0 }, total_queued_tasks: 1, scheduled_pending_tasks: 0, checked_at: "2026-04-04T10:10:00Z", last_successful_queue_check: "2026-04-04T10:10:00Z", inspection_error: null },
    });
    if (path === "/monitoring/metrics") return response({
      generated_at: "2026-04-04T10:10:00Z",
      tasks: { total_created: 2, retained_total: 2, pending: 1, in_progress: 0, completed: 1, failed: 0, cancelled: 0 },
      executions: { total_successful_executions: 1, total_failed_executions: 0, average_execution_duration_ms: 20, maximum_execution_duration_ms: 20, task_success_rate: 1, task_failure_rate: 0 },
      retries: { total_retry_attempts: 1, tasks_awaiting_retries: 0, retry_exhaustion_count: 0, active_dlq_records: 0, resolved_dlq_records: 0, manual_dlq_redrive_count: 0, most_recent_failure_at: null, common_failure_categories: [] },
    });
    if (path === "/monitoring/workers") return response({
      generated_at: "2026-04-04T10:10:00Z", offline_timeout_seconds: 30,
      counts: { total: 1, active: 1, idle: 0, offline: 0 }, truncated: false,
      workers: [{ worker_id: "worker-a", host_name: "node-01", process_id: 24, worker_version: "3.12", status: "active", started_at: "2026-04-04T10:00:00Z", last_heartbeat_at: "2026-04-04T10:10:00Z", heartbeat_age_seconds: 1, current_task_id: "t-pending", completed_task_count: 5, failed_task_count: 1, total_processed_task_count: 7 }],
    });
    if (path === "/monitoring/queues") return response({ status: "healthy", redis_status: "available", database_status: "available", depths: { high: 1, medium: 0, low: 0 }, total_queued_tasks: 1, scheduled_pending_tasks: 0, checked_at: "2026-04-04T10:10:00Z", last_successful_queue_check: "2026-04-04T10:10:00Z", inspection_error: null });
    if (path === "/monitoring/failures") return response({ generated_at: "2026-04-04T10:10:00Z", retries: { total_retry_attempts: 1, tasks_awaiting_retries: 0, retry_exhaustion_count: 0, active_dlq_records: 0, resolved_dlq_records: 0, manual_dlq_redrive_count: 0, most_recent_failure_at: null, common_failure_categories: [] }, recent_failures: [], truncated: false });
    if (path === "/tasks" && options.method === "POST") {
      const task = { ...JSON.parse(options.body), task_id: "t-created", status: "pending", retry_count: 0, max_retries: 3, last_error: null, created_at: "2026-04-04T10:00:00Z", updated_at: "2026-04-04T10:00:00Z", scheduled_at: null };
      taskRecords.unshift(task);
      return response(task, 201);
    }
    if (path === "/tasks") return response(taskRecords);
    const taskMatch = path.match(/^\/tasks\/([^/]+)(?:\/(cancel))?$/);
    if (taskMatch) {
      const task = taskRecords.find((item) => item.task_id === taskMatch[1]);
      if (!task) return response({ detail: "Task not found" }, 404);
      if (taskMatch[2]) {
        task.status = "cancelled";
        return response(task);
      }
      return response(task);
    }
    if (path === "/dead-letter-tasks" && !options.method) return response(dlqRecords);
    const dlqMatch = path.match(/^\/dead-letter-tasks\/([^/]+)(?:\/(retry))?$/);
    if (dlqMatch) {
      const record = dlqRecords.find((item) => item.task_id === dlqMatch[1]);
      if (!record) return response({ detail: "Dead-letter task not found" }, 404);
      if (dlqMatch[2]) {
        record.resolved_at = "2026-04-04T10:20:00Z";
        return response({ ...taskRecords[0], task_id: record.task_id, name: record.name, status: "pending" }, 202);
      }
      return response(record);
    }
    return response({ detail: `Unhandled mock path ${path}` }, 404);
  });
}

beforeEach(() => {
  taskRecords = structuredClone(initialTasks);
  dlqRecords = [{
    task_id: "t-failed", name: "Failed sync", description: "Remote sync", priority: "high", scheduled_at: null,
    original_created_at: "2026-04-03T08:00:00Z", max_retries: 3, retry_count: 3, last_error: "TimeoutError",
    first_failed_at: "2026-04-03T08:10:00Z", failed_at: "2026-04-03T08:11:00Z", failure_count: 1,
    redrive_count: 0, resolved_at: null,
  }];
  vi.stubGlobal("fetch", mockBackend());
  vi.spyOn(window, "confirm").mockReturnValue(true);
});

afterEach(() => {
  cleanup();
  vi.restoreAllMocks();
  vi.unstubAllGlobals();
});

async function openPage(user, label) {
  await user.click(screen.getByRole("button", { name: label, exact: true }));
}

describe("operations dashboard", () => {
  it("renders real task metrics on the dashboard", async () => {
    render(<App />);
    expect(await screen.findByText("Operations dashboard")).toBeInTheDocument();
    expect(await screen.findByText("Total tasks")).toBeInTheDocument();
    expect(screen.getByText("Task success rate 100.0%")).toBeInTheDocument();
  });

  it("shows loading then a useful backend-unavailable error", async () => {
    vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new TypeError("offline")));
    render(<App />);
    expect(screen.getByText("Connecting to monitoring API…")).toBeInTheDocument();
    expect(await screen.findByRole("alert")).toHaveTextContent("Unable to reach the backend");
  });

  it("creates tasks with priority and optional idempotency key", async () => {
    const user = userEvent.setup();
    const fetchMock = mockBackend();
    vi.stubGlobal("fetch", fetchMock);
    render(<App />);
    await openPage(user, "Tasks");
    await user.click(await screen.findByRole("button", { name: /Create task/i }));
    await user.type(screen.getByLabelText("Task name"), "Created by operator");
    await user.selectOptions(screen.getByLabelText("Priority"), "high");
    await user.type(screen.getByLabelText(/Idempotency key/i), "operator-key");
    await user.click(screen.getByRole("button", { name: "Create task" }));
    expect(await screen.findByRole("status")).toHaveTextContent("created successfully");
    const createCall = fetchMock.mock.calls.find(([url, options]) => new URL(url, "http://localhost").pathname === "/tasks" && options.method === "POST");
    expect(JSON.parse(createCall[1].body)).toMatchObject({ name: "Created by operator", priority: "high" });
    expect(createCall[1].headers["Idempotency-Key"]).toBe("operator-key");
  });

  it("filters tasks by search and status", async () => {
    const user = userEvent.setup();
    render(<App />);
    await openPage(user, "Tasks");
    expect(await screen.findByText("Pending report")).toBeInTheDocument();
    await user.selectOptions(screen.getByLabelText("Filter by status"), "completed");
    expect(screen.getByText("Completed export")).toBeInTheDocument();
    expect(screen.queryByText("Pending report")).not.toBeInTheDocument();
    await user.clear(screen.getByRole("textbox", { name: "Search tasks" }));
    await user.type(screen.getByRole("textbox", { name: "Search tasks" }), "does not exist");
    expect(screen.getByText("No matching tasks")).toBeInTheDocument();
  });

  it("does not let an older task detail request replace the latest selection", async () => {
    const user = userEvent.setup();
    const backend = mockBackend();
    let resolvePending;
    let resolveCompleted;
    const fetchMock = vi.fn((url, options = {}) => {
      const path = new URL(url, "http://localhost").pathname;
      if (path === "/tasks/t-pending") {
        return new Promise((resolve) => {
          resolvePending = () => resolve(response(initialTasks[0]));
        });
      }
      if (path === "/tasks/t-done") {
        return new Promise((resolve) => {
          resolveCompleted = () => resolve(response(initialTasks[1]));
        });
      }
      return backend(url, options);
    });
    vi.stubGlobal("fetch", fetchMock);
    render(<App />);
    await openPage(user, "Tasks");
    await user.click(await screen.findByRole("button", { name: "Pending report" }));
    await user.click(screen.getByRole("button", { name: "Completed export" }));

    resolveCompleted();
    expect(
      await screen.findByRole("heading", { name: "Completed export" }),
    ).toBeInTheDocument();
    resolvePending();

    await waitFor(() => {
      expect(
        screen.getByRole("heading", { name: "Completed export" }),
      ).toBeInTheDocument();
      expect(
        screen.queryByRole("heading", { name: "Pending report" }),
      ).not.toBeInTheDocument();
    });
  });

  it("confirms and cancels an eligible pending task", async () => {
    const user = userEvent.setup();
    render(<App />);
    await openPage(user, "Tasks");
    const row = (await screen.findByText("Pending report")).closest("tr");
    await user.click(within(row).getByRole("button", { name: "Cancel" }));
    expect(window.confirm).toHaveBeenCalled();
    expect(await within(row).findByText("cancelled")).toBeInTheDocument();
  });

  it("displays worker health and attempt counters", async () => {
    const user = userEvent.setup();
    render(<App />);
    await openPage(user, "Workers");
    expect(await screen.findByText("worker-a")).toBeInTheDocument();
    expect(screen.getByText("5")).toBeInTheDocument();
    expect(screen.getByText("7")).toBeInTheDocument();
    expect(screen.getByText("active")).toBeInTheDocument();
  });

  it("loads dead-letter details and confirms redrive", async () => {
    const user = userEvent.setup();
    const fetchMock = mockBackend();
    vi.stubGlobal("fetch", fetchMock);
    render(<App />);
    await openPage(user, "Dead Letter Queue");
    await user.click(await screen.findByRole("button", { name: "Failed sync" }));
    expect(await screen.findByText("TimeoutError")).toBeInTheDocument();
    await user.click(within(screen.getByRole("dialog")).getByRole("button", { name: "Retry task" }));
    expect(window.confirm).toHaveBeenCalled();
    expect(await screen.findByRole("status")).toHaveTextContent("reset to pending");
    expect(fetchMock.mock.calls.some(([url, options]) => new URL(url, "http://localhost").pathname === "/dead-letter-tasks/t-failed/retry" && options.method === "POST")).toBe(true);
  });

  it("navigates to queue monitoring", async () => {
    const user = userEvent.setup();
    render(<App />);
    await openPage(user, "Queues");
    expect(await screen.findByText("Priority queues")).toBeInTheDocument();
    expect(screen.getByText("High priority")).toBeInTheDocument();
  });
});
