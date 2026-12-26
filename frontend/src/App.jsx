import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  Activity,
  AlertTriangle,
  Boxes,
  CheckCircle2,
  ChevronRight,
  CircleHelp,
  Clock3,
  Gauge,
  LayoutDashboard,
  ListTodo,
  Menu,
  RefreshCw,
  Server,
  ShieldAlert,
  X,
} from "lucide-react";
import { api } from "./api.js";
import { MonitoringProvider, useMonitoring } from "./MonitoringContext.jsx";
import {
  Alert,
  BackendNotice,
  EmptyState,
  formatDate,
  formatPercent,
  LoadingState,
  MetricCard,
  OutcomeBars,
  PageHeading,
  Panel,
  StatusPill,
  WorkerStateIcon,
} from "./components.jsx";

const navigation = [
  { id: "dashboard", label: "Dashboard", icon: LayoutDashboard },
  { id: "tasks", label: "Tasks", icon: ListTodo },
  { id: "workers", label: "Workers", icon: Server },
  { id: "queues", label: "Queues", icon: Boxes },
  { id: "failures", label: "Failures", icon: AlertTriangle },
  { id: "dead-letter", label: "Dead Letter Queue", icon: ShieldAlert },
];

const titles = Object.fromEntries(navigation.map(({ id, label }) => [id, label]));

export default function App() {
  return (
    <MonitoringProvider>
      <DashboardApp />
    </MonitoringProvider>
  );
}

function DashboardApp() {
  const [page, setPage] = useState("dashboard");
  const [mobileNavOpen, setMobileNavOpen] = useState(false);
  const { refresh, lastUpdated, loading } = useMonitoring();
  const navigate = (nextPage) => {
    setPage(nextPage);
    setMobileNavOpen(false);
  };

  return (
    <div className="app-shell">
      {mobileNavOpen && <button className="mobile-backdrop" aria-label="Close navigation" onClick={() => setMobileNavOpen(false)} />}
      <aside className={`sidebar ${mobileNavOpen ? "sidebar-open" : ""}`}>
        <div className="brand">
          <div className="brand-mark"><Activity size={21} aria-hidden="true" /></div>
          <div><strong>Taskflow</strong><span>ENGINE CONTROL</span></div>
          <button className="icon-button mobile-close" aria-label="Close navigation" onClick={() => setMobileNavOpen(false)}><X size={19} /></button>
        </div>
        <div className="workspace-label">WORKSPACE</div>
        <nav className="primary-nav" aria-label="Main navigation">
          {navigation.map(({ id, label, icon: Icon }) => (
            <button
              type="button"
              key={id}
              className={`nav-item ${page === id ? "nav-item-active" : ""}`}
              aria-current={page === id ? "page" : undefined}
              onClick={() => navigate(id)}
            >
              <Icon size={18} aria-hidden="true" /><span>{label}</span>
              {page === id && <ChevronRight className="nav-chevron" size={15} aria-hidden="true" />}
            </button>
          ))}
        </nav>
        <div className="sidebar-bottom">
          <div className="sidebar-health"><span className="health-dot" /><span>Monitoring enabled</span></div>
          <div className="sidebar-version"><CircleHelp size={15} /> DistributedTaskEngine</div>
        </div>
      </aside>

      <main className="main-area">
        <header className="topbar">
          <button className="icon-button mobile-menu" aria-label="Open navigation" onClick={() => setMobileNavOpen(true)}><Menu size={21} /></button>
          <div className="breadcrumb"><span>Operations</span><ChevronRight size={14} /><strong>{titles[page]}</strong></div>
          <div className="topbar-tools">
            <span className="updated-at">{lastUpdated ? `Updated ${formatDate(lastUpdated)}` : "Waiting for API"}</span>
            <button className="button button-secondary refresh-button" type="button" onClick={refresh} disabled={loading} aria-label="Refresh monitoring data">
              <RefreshCw size={16} className={loading ? "spin" : ""} /> <span>Refresh</span>
            </button>
          </div>
        </header>
        <div className="page-content">
          {page === "dashboard" && <OverviewPage onNavigate={navigate} />}
          {page === "tasks" && <TasksPage />}
          {page === "workers" && <WorkersPage />}
          {page === "queues" && <QueuesPage />}
          {page === "failures" && <FailuresPage />}
          {page === "dead-letter" && <DeadLetterPage />}
          <footer className="page-footer">DistributedTaskEngine <span>•</span> Live operational data from FastAPI</footer>
        </div>
      </main>
    </div>
  );
}

function OverviewPage({ onNavigate }) {
  const { data, errors, loading } = useMonitoring();
  const metrics = data.metrics;
  const overview = data.overview;
  const tasks = metrics?.tasks ?? overview?.tasks;
  const executions = metrics?.executions ?? overview?.executions;
  const retries = metrics?.retries ?? overview?.retries;
  const taskValues = [
    { label: "Pending", value: tasks?.pending ?? 0, tone: "amber" },
    { label: "In progress", value: tasks?.in_progress ?? 0, tone: "blue" },
    { label: "Completed", value: tasks?.completed ?? 0, tone: "green" },
    { label: "Failed", value: tasks?.failed ?? 0, tone: "red" },
    { label: "Cancelled", value: tasks?.cancelled ?? 0, tone: "muted" },
  ];
  return (
    <>
      <PageHeading eyebrow="SYSTEM OVERVIEW" title="Operations dashboard" description="A real-time view of task processing, worker health, and queue depth." />
      {loading && !overview && <LoadingState label="Connecting to monitoring API…" />}
      {!overview && errors.overview && <BackendNotice error={errors.overview} />}
      {overview && overview.application_status !== "healthy" && (
        <Alert tone="warning">System status is degraded. Database: {overview.database_status}; Redis: {overview.redis_status}.</Alert>
      )}
      <div className="metric-grid">
        <MetricCard label="Total tasks" value={tasks?.retained_total} note={`${tasks?.total_created ?? "—"} created lifetime`} icon={ListTodo} tone="blue" />
        <MetricCard label="Pending" value={tasks?.pending} note={`${overview?.queues?.scheduled_pending_tasks ?? "—"} scheduled`} icon={Clock3} tone="amber" />
        <MetricCard label="In progress" value={tasks?.in_progress} note="Current task state" icon={Activity} tone="violet" />
        <MetricCard label="Completed" value={tasks?.completed} note={`Task success rate ${formatPercent(executions?.task_success_rate)}`} icon={CheckCircle2} tone="green" />
        <MetricCard label="Failed" value={tasks?.failed} note={`Task failure rate ${formatPercent(executions?.task_failure_rate)}`} icon={AlertTriangle} tone="red" />
        <MetricCard label="Cancelled" value={tasks?.cancelled} note="Cancelled task records" icon={X} tone="slate" />
        <MetricCard label="Total retries" value={retries?.total_retry_attempts} note="Execution attempts marked as retry" icon={RefreshCw} tone="blue" />
        <MetricCard label="Active DLQ records" value={retries?.active_dlq_records} note={`${retries?.resolved_dlq_records ?? "—"} resolved`} icon={ShieldAlert} tone="amber" />
      </div>
      <div className="content-grid overview-grid">
        <Panel title="Task status" subtitle="Current retained task records, counted once each" action={<button className="text-button" onClick={() => onNavigate("tasks")}>View tasks <ChevronRight size={15} /></button>}>
          <OutcomeBars values={taskValues} label="Current task records by status" />
          <div className="chart-footnote">Task outcomes are status counts, not execution-attempt counts.</div>
        </Panel>
        <Panel title="System health" subtitle={`Snapshot ${formatDate(overview?.generated_at)}`}>
          <div className="health-summary">
            <HealthRow label="Application" value={overview?.application_status} />
            <HealthRow label="Database" value={overview?.database_status} />
            <HealthRow label="Redis" value={overview?.redis_status} />
            <HealthRow label="Workers online" value={overview?.workers ? `${overview.workers.active + overview.workers.idle} / ${overview.workers.total}` : "—"} />
            <HealthRow label="Queued tasks" value={overview?.queues?.total_queued_tasks ?? "Unavailable"} />
          </div>
          {errors.metrics && <p className="inline-warning">Metrics endpoint unavailable: {errors.metrics.message}</p>}
        </Panel>
      </div>
      {errors.overview && overview && <BackendNotice error={errors.overview} />}
    </>
  );
}

function HealthRow({ label, value }) {
  return <div className="health-row"><span>{label}</span><strong className={String(value).includes("unavailable") || value === "degraded" ? "text-danger" : ""}>{value ?? "—"}</strong></div>;
}

function TasksPage() {
  const [tasks, setTasks] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [notice, setNotice] = useState(null);
  const [search, setSearch] = useState("");
  const [statusFilter, setStatusFilter] = useState("");
  const [priorityFilter, setPriorityFilter] = useState("");
  const [showForm, setShowForm] = useState(false);
  const [selectedTask, setSelectedTask] = useState(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const detailRequestId = useRef(0);

  const loadTasks = useCallback(async (signal) => {
    setLoading(true);
    try {
      setTasks(await api.tasks({ signal }));
      setError(null);
    } catch (loadError) {
      if (loadError?.name !== "AbortError") setError(loadError);
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, []);

  useEffect(() => {
    const controller = new AbortController();
    loadTasks(controller.signal);
    return () => {
      controller.abort();
      detailRequestId.current += 1;
    };
  }, [loadTasks]);

  const filteredTasks = useMemo(() => tasks.filter((task) => {
    const query = search.trim().toLowerCase();
    return (!query || `${task.name} ${task.task_id} ${task.description ?? ""}`.toLowerCase().includes(query))
      && (!statusFilter || task.status === statusFilter)
      && (!priorityFilter || task.priority === priorityFilter);
  }), [tasks, search, statusFilter, priorityFilter]);

  const openTask = async (taskId) => {
    const requestId = ++detailRequestId.current;
    setDetailLoading(true);
    setSelectedTask(null);
    try {
      const task = await api.task(taskId);
      if (requestId === detailRequestId.current) setSelectedTask(task);
    } catch (loadError) {
      if (requestId === detailRequestId.current) setError(loadError);
    } finally {
      if (requestId === detailRequestId.current) setDetailLoading(false);
    }
  };

  const cancelTask = async (task) => {
    if (!window.confirm(`Cancel pending task “${task.name}”?`)) return;
    try {
      const updated = await api.cancelTask(task.task_id);
      setTasks((current) => current.map((item) => item.task_id === updated.task_id ? updated : item));
      setNotice({ tone: "success", text: `Task “${updated.name}” was cancelled.` });
      setError(null);
    } catch (cancelError) {
      setError(cancelError);
      setNotice(null);
    }
  };

  const createTask = async (payload, key) => {
    try {
      const created = await api.createTask(payload, key);
      setShowForm(false);
      setNotice({ tone: "success", text: `Task “${created.name}” created successfully.` });
      setError(null);
      await loadTasks();
    } catch (createError) {
      setError(createError);
      setNotice(null);
      throw createError;
    }
  };

  return (
    <>
      <PageHeading eyebrow="TASK MANAGEMENT" title="Tasks" description="Search, filter, inspect, and manage task records." actions={<button className="button button-primary" onClick={() => setShowForm(true)}>＋ <span>Create task</span></button>} />
      {notice && <Alert tone={notice.tone} onDismiss={() => setNotice(null)}>{notice.text}</Alert>}
      {error && <BackendNotice error={error} />}
      <Panel title="Task registry" subtitle={`${filteredTasks.length} of ${tasks.length} task records`}>
        <div className="filter-toolbar">
          <label className="search-field"><span className="sr-only">Search tasks</span><input aria-label="Search tasks" value={search} onChange={(event) => setSearch(event.target.value)} placeholder="Search by name, ID, or description…" /></label>
          <label><span className="sr-only">Filter by status</span><select aria-label="Filter by status" value={statusFilter} onChange={(event) => setStatusFilter(event.target.value)}><option value="">All statuses</option>{["pending", "in_progress", "completed", "failed", "cancelled"].map((item) => <option key={item} value={item}>{item.replace("_", " ")}</option>)}</select></label>
          <label><span className="sr-only">Filter by priority</span><select aria-label="Filter by priority" value={priorityFilter} onChange={(event) => setPriorityFilter(event.target.value)}><option value="">All priorities</option>{["high", "medium", "low"].map((item) => <option key={item}>{item}</option>)}</select></label>
        </div>
        {loading ? <LoadingState label="Loading tasks…" /> : filteredTasks.length === 0 ? <EmptyState title={tasks.length ? "No matching tasks" : "No tasks yet"}>{tasks.length ? "Try adjusting the search or filters." : "Create a task to begin monitoring work."}</EmptyState> : (
          <div className="table-scroll">
            <table><thead><tr><th>Task</th><th>Priority</th><th>Status</th><th>Created</th><th>Scheduled</th><th>Retries</th><th>Actions</th></tr></thead>
              <tbody>{filteredTasks.map((task) => <tr key={task.task_id}>
                <td><button className="table-link task-name" onClick={() => openTask(task.task_id)}>{task.name}</button><span className="cell-subtext mono">{task.task_id}</span></td>
                <td><PriorityLabel priority={task.priority} /></td><td><StatusPill status={task.status} /></td>
                <td className="nowrap">{formatDate(task.created_at)}</td><td className="nowrap">{formatDate(task.scheduled_at)}</td>
                <td>{task.retry_count} / {task.max_retries}</td>
                <td>{task.status === "pending" && <button className="button button-small button-danger" onClick={() => cancelTask(task)}>Cancel</button>}</td>
              </tr>)}</tbody>
            </table>
          </div>
        )}
      </Panel>
      {showForm && <TaskCreateDialog onClose={() => setShowForm(false)} onCreate={createTask} />}
      {detailLoading && <div className="modal-backdrop"><div className="dialog-card"><LoadingState label="Loading task details…" /></div></div>}
      {selectedTask && <TaskDetailDialog task={selectedTask} onClose={() => setSelectedTask(null)} />}
    </>
  );
}

function PriorityLabel({ priority }) {
  return <span className={`priority-label priority-${priority}`}><span />{priority}</span>;
}

function TaskCreateDialog({ onClose, onCreate }) {
  useEscapeToClose(onClose);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState(null);
  const submit = async (event) => {
    event.preventDefault();
    const form = new FormData(event.currentTarget);
    const scheduledLocal = form.get("scheduled_at");
    const payload = {
      name: form.get("name").trim(),
      description: form.get("description").trim() || null,
      priority: form.get("priority"),
      ...(scheduledLocal ? { scheduled_at: new Date(scheduledLocal).toISOString() } : {}),
    };
    setSubmitting(true);
    setError(null);
    try {
      await onCreate(payload, form.get("idempotency_key").trim() || null);
    } catch (createError) {
      setError(createError);
    } finally {
      setSubmitting(false);
    }
  };
  return (
    <div className="modal-backdrop" onMouseDown={(event) => event.target === event.currentTarget && onClose()}>
      <section className="dialog-card" role="dialog" aria-modal="true" aria-labelledby="create-task-title">
        <div className="dialog-heading"><div><p className="eyebrow">TASK REGISTRY</p><h2 id="create-task-title">Create task</h2></div><button className="icon-button" aria-label="Close dialog" onClick={onClose}><X size={19} /></button></div>
        {error && <BackendNotice error={error} />}
        <form className="form-grid" onSubmit={submit}>
          <label className="field-full">Task name<input name="name" required maxLength={200} autoFocus /></label>
          <label className="field-full">Description <span className="optional">(optional)</span><textarea name="description" rows="3" maxLength={2000} /></label>
          <label>Priority<select name="priority" defaultValue="medium"><option value="high">High</option><option value="medium">Medium</option><option value="low">Low</option></select></label>
          <label>Schedule for <span className="optional">(optional)</span><input name="scheduled_at" type="datetime-local" /></label>
          <label className="field-full">Idempotency key <span className="optional">(optional, max 255 chars)</span><input name="idempotency_key" maxLength={255} /></label>
          <div className="field-full form-actions"><button type="button" className="button button-secondary" onClick={onClose}>Cancel</button><button type="submit" className="button button-primary" disabled={submitting}>{submitting ? "Creating…" : "Create task"}</button></div>
        </form>
      </section>
    </div>
  );
}

function TaskDetailDialog({ task, onClose }) {
  useEscapeToClose(onClose);
  return (
    <div className="modal-backdrop" onMouseDown={(event) => event.target === event.currentTarget && onClose()}>
      <section className="dialog-card" role="dialog" aria-modal="true" aria-labelledby="task-detail-title">
        <div className="dialog-heading"><div><p className="eyebrow">TASK DETAILS</p><h2 id="task-detail-title">{task.name}</h2></div><button className="icon-button" aria-label="Close dialog" onClick={onClose}><X size={19} /></button></div>
        <dl className="detail-grid">
          <DetailItem label="Task ID" value={task.task_id} mono /><DetailItem label="Status" value={<StatusPill status={task.status} />} /><DetailItem label="Priority" value={<PriorityLabel priority={task.priority} />} />
          <DetailItem label="Created" value={formatDate(task.created_at)} /><DetailItem label="Updated" value={formatDate(task.updated_at)} /><DetailItem label="Scheduled" value={formatDate(task.scheduled_at)} />
          <DetailItem label="Retry count" value={`${task.retry_count} / ${task.max_retries}`} /><DetailItem label="Last error" value={task.last_error || "None"} /><DetailItem label="Description" value={task.description || "No description"} />
        </dl>
      </section>
    </div>
  );
}

function DetailItem({ label, value, mono }) {
  return <div className="detail-item"><dt>{label}</dt><dd className={mono ? "mono" : ""}>{value}</dd></div>;
}

function useEscapeToClose(onClose) {
  useEffect(() => {
    const handleKeyDown = (event) => {
      if (event.key === "Escape") onClose();
    };
    window.addEventListener("keydown", handleKeyDown);
    return () => window.removeEventListener("keydown", handleKeyDown);
  }, [onClose]);
}

function WorkersPage() {
  const { data, errors, loading } = useMonitoring();
  const payload = data.workers;
  return (
    <>
      <PageHeading eyebrow="INFRASTRUCTURE" title="Workers" description="Heartbeat health and cumulative execution counters for registered workers." />
      {errors.workers && !payload && <BackendNotice error={errors.workers} />}
      <div className="metric-grid metric-grid-compact">
        <MetricCard label="Registered" value={payload?.counts.total} icon={Server} tone="blue" />
        <MetricCard label="Active" value={payload?.counts.active} note="Recent heartbeat, processing" icon={Activity} tone="green" />
        <MetricCard label="Idle" value={payload?.counts.idle} note="Recent heartbeat, available" icon={Clock3} tone="amber" />
        <MetricCard label="Offline" value={payload?.counts.offline} note={`Timeout ${payload?.offline_timeout_seconds ?? "—"} sec`} icon={AlertTriangle} tone="red" />
      </div>
      <Panel title="Worker registry" subtitle={`Heartbeat snapshot ${formatDate(payload?.generated_at)}`}>
        {loading && !payload ? <LoadingState label="Loading worker heartbeats…" /> : !payload?.workers?.length ? <EmptyState title="No workers registered">Worker records appear after a worker process registers.</EmptyState> : (
          <div className="table-scroll"><table><thead><tr><th>Worker</th><th>Status</th><th>Last heartbeat</th><th>Current task</th><th>Completed attempts</th><th>Failed attempts</th><th>Processed attempts</th></tr></thead>
            <tbody>{payload.workers.map((worker) => <tr key={worker.worker_id}>
              <td><strong className="worker-name">{worker.worker_id}</strong><span className="cell-subtext">{worker.host_name} · PID {worker.process_id}{worker.worker_version ? ` · v${worker.worker_version}` : ""}</span></td>
              <td><span className={`worker-status worker-${worker.status}`}><WorkerStateIcon status={worker.status} /><StatusPill status={worker.status} /></span></td>
              <td className="nowrap">{formatDate(worker.last_heartbeat_at)}<span className="cell-subtext">{worker.heartbeat_age_seconds.toFixed(1)}s ago</span></td>
              <td className="mono">{worker.current_task_id || "—"}</td><td>{worker.completed_task_count}</td><td>{worker.failed_task_count}</td><td>{worker.total_processed_task_count}</td>
            </tr>)}</tbody>
          </table></div>
        )}
      </Panel>
      {payload?.truncated && <p className="inline-warning">Worker list is truncated by the API to the 500 most recent records.</p>}
      {errors.workers && payload && <BackendNotice error={errors.workers} />}
    </>
  );
}

function QueuesPage() {
  const { data, errors, loading } = useMonitoring();
  const queue = data.queues ?? data.overview?.queues;
  const values = ["high", "medium", "low"].map((priority) => ({
    label: `${priority[0].toUpperCase()}${priority.slice(1)} priority`,
    value: queue?.depths?.[priority] ?? 0,
    tone: priority,
  }));
  const unavailable = queue?.redis_status === "unavailable";
  return (
    <>
      <PageHeading eyebrow="THROUGHPUT" title="Priority queues" description="Redis list depths are read-only snapshots and do not consume queued tasks." />
      {errors.queues && !queue && <BackendNotice error={errors.queues} />}
      {unavailable && <Alert tone="warning">Redis queue inspection is unavailable. Queue depths are not reported as zero.{queue.inspection_error ? ` Inspection error: ${queue.inspection_error}.` : ""}</Alert>}
      <div className="queue-summary">
        <MetricCard label="Total queued tasks" value={queue?.total_queued_tasks} note={queue?.status === "healthy" ? "Redis list depth total" : "Unavailable while Redis is offline"} icon={Boxes} tone="blue" />
        <MetricCard label="Scheduled pending" value={queue?.scheduled_pending_tasks} note="Separate SQLite count; not included in queue depth" icon={Clock3} tone="violet" />
        <MetricCard label="Redis status" value={queue?.redis_status ?? "—"} note={queue?.status === "healthy" ? "Queue inspection healthy" : "Queue inspection degraded"} icon={Gauge} tone={unavailable ? "red" : "green"} />
      </div>
      <Panel title="Queue depth by priority" subtitle={`Inspected ${formatDate(queue?.checked_at)}`}>
        {loading && !queue ? <LoadingState label="Inspecting Redis queues…" /> : (
          <>
            <div className="queue-cards">{values.map(({ label, value, tone }) => (
              <article className={`queue-card queue-${tone}`} key={tone}><div className="queue-card-top"><span className="queue-dot" />{label}</div><strong>{unavailable || queue?.depths?.[tone] == null ? "—" : value}</strong><span>tasks waiting in Redis</span><div className="queue-meter"><i style={{ width: `${unavailable ? 0 : Math.min(value * 4, 100)}%` }} /></div></article>
            ))}</div>
            <div className="health-row queue-health-row"><span>Database status</span><StatusPill status={queue?.database_status} /></div>
            <div className="health-row queue-health-row"><span>Last successful inspection</span><strong>{formatDate(queue?.last_successful_queue_check)}</strong></div>
            {queue?.inspection_error && <div className="health-row queue-health-row"><span>Inspection error category</span><strong className="text-danger">{queue.inspection_error}</strong></div>}
          </>
        )}
      </Panel>
      {errors.queues && queue && <BackendNotice error={errors.queues} />}
    </>
  );
}

function FailuresPage() {
  const { data, errors, loading } = useMonitoring();
  const payload = data.failures;
  const tasks = data.metrics?.tasks ?? data.overview?.tasks;
  const executions = data.metrics?.executions ?? data.overview?.executions;
  const retries = payload?.retries ?? data.metrics?.retries;
  const statusChart = [
    { label: "Completed tasks", value: tasks?.completed ?? 0, tone: "green" },
    { label: "Failed tasks", value: tasks?.failed ?? 0, tone: "red" },
  ];
  const attemptChart = [
    { label: "Successful executions", value: executions?.total_successful_executions ?? 0, tone: "green" },
    { label: "Failed executions", value: executions?.total_failed_executions ?? 0, tone: "red" },
  ];
  return (
    <>
      <PageHeading eyebrow="RELIABILITY" title="Failures & retries" description="Inspect task outcomes, recorded execution attempts, and retry pressure." />
      {errors.failures && !payload && <BackendNotice error={errors.failures} />}
      <div className="metric-grid metric-grid-compact">
        <MetricCard label="Failed tasks" value={tasks?.failed} note="Unique retained task records" icon={AlertTriangle} tone="red" />
        <MetricCard label="Failed executions" value={executions?.total_failed_executions} note="Failed execution attempts" icon={Activity} tone="amber" />
        <MetricCard label="Retry attempts" value={retries?.total_retry_attempts} note={`${retries?.tasks_awaiting_retries ?? "—"} pending tasks awaiting retry`} icon={RefreshCw} tone="blue" />
        <MetricCard label="Retry exhaustion" value={retries?.retry_exhaustion_count} note="Recorded terminal-failure events" icon={ShieldAlert} tone="violet" />
      </div>
      <div className="content-grid">
        <Panel title="Task outcomes" subtitle="Status-based counts; each retained task is counted once"><OutcomeBars values={statusChart} label="Completed and failed task records" /><div className="chart-footnote">Rates: task success {formatPercent(executions?.task_success_rate)} · task failure {formatPercent(executions?.task_failure_rate)}</div></Panel>
        <Panel title="Execution attempts" subtitle="Attempt-based totals from persisted execution history"><OutcomeBars values={attemptChart} label="Successful and failed execution attempts" /><div className="chart-footnote">Execution attempts may include retries and can exceed task counts.</div></Panel>
      </div>
      <Panel title="Recent failure history" subtitle="Up to 50 failed or interrupted execution attempts, newest first">
        {loading && !payload ? <LoadingState label="Loading failure history…" /> : !payload?.recent_failures?.length ? <EmptyState title="No recent failures">No failed or interrupted execution attempts were returned.</EmptyState> : (
          <div className="table-scroll"><table><thead><tr><th>Task ID</th><th>Outcome</th><th>Failed at</th><th>Reason category</th><th>Retry attempt</th><th>Current task status</th><th>Attempts</th></tr></thead><tbody>
            {payload.recent_failures.map((item, index) => <tr key={`${item.task_id}-${item.execution_at}-${index}`}><td className="mono">{item.task_id}</td><td><StatusPill status={item.outcome} /></td><td className="nowrap">{formatDate(item.execution_at)}</td><td>{item.error_category || "—"}</td><td>{item.retry_attempt ? "Yes" : "No"}</td><td>{item.current_task_status ? <StatusPill status={item.current_task_status} /> : "Task deleted"}</td><td>{item.retry_count == null ? "—" : `${item.retry_count} / ${item.max_retries}`}</td></tr>)}
          </tbody></table></div>
        )}
      </Panel>
      {retries?.common_failure_categories?.length > 0 && <Panel title="Common failure categories" subtitle="Aggregated failed and interrupted attempts">{retries.common_failure_categories.map((item) => <div className="health-row" key={item.category}><span>{item.category}</span><strong>{item.count} attempts</strong></div>)}</Panel>}
      {payload?.truncated && <p className="inline-warning">Failure history is limited to 50 recent records by the API.</p>}
      {errors.failures && payload && <BackendNotice error={errors.failures} />}
    </>
  );
}

function DeadLetterPage() {
  const [records, setRecords] = useState([]);
  const [loading, setLoading] = useState(true);
  const [error, setError] = useState(null);
  const [notice, setNotice] = useState(null);
  const [selected, setSelected] = useState(null);
  const [detailLoading, setDetailLoading] = useState(false);
  const [retrying, setRetrying] = useState(false);
  const detailRequestId = useRef(0);
  const { refresh: refreshMonitoring } = useMonitoring();
  const load = useCallback(async (signal) => {
    setLoading(true);
    try {
      setRecords(await api.deadLetters({ signal }));
      setError(null);
    } catch (loadError) {
      if (loadError?.name !== "AbortError") setError(loadError);
    } finally {
      if (!signal?.aborted) setLoading(false);
    }
  }, []);
  useEffect(() => {
    const controller = new AbortController();
    load(controller.signal);
    return () => {
      controller.abort();
      detailRequestId.current += 1;
    };
  }, [load]);

  const openRecord = async (taskId) => {
    const requestId = ++detailRequestId.current;
    setSelected(null);
    setDetailLoading(true);
    try {
      const record = await api.deadLetter(taskId);
      if (requestId === detailRequestId.current) setSelected(record);
    } catch (detailError) {
      if (requestId === detailRequestId.current) setError(detailError);
    } finally {
      if (requestId === detailRequestId.current) setDetailLoading(false);
    }
  };
  const retry = async (record) => {
    const accepted = window.confirm(`Retry dead-letter task “${record.name}”? It will be reset to pending.`);
    if (!accepted) return;
    setRetrying(true);
    try {
      const task = await api.retryDeadLetter(record.task_id);
      setNotice({ tone: "success", text: `Task ${task.task_id} was reset to pending for retry.` });
      setSelected(null);
      setError(null);
      await load();
      refreshMonitoring();
    } catch (retryError) {
      setError(retryError);
      setNotice(null);
    } finally {
      setRetrying(false);
    }
  };

  return (
    <>
      <PageHeading eyebrow="RECOVERY" title="Dead letter queue" description="Terminal failures held for operator review. Redrive retries the original task ID." />
      {notice && <Alert tone={notice.tone} onDismiss={() => setNotice(null)}>{notice.text}</Alert>}
      {error && <BackendNotice error={error} />}
      <Panel title="Dead-letter records" subtitle={`${records.length} records · active records are retryable only when the original task is still failed`}>
        {loading ? <LoadingState label="Loading dead-letter records…" /> : !records.length ? <EmptyState title="Dead letter queue is clear">Records appear when tasks exhaust their configured retries.</EmptyState> : (
          <div className="table-scroll"><table><thead><tr><th>Task</th><th>Priority</th><th>Failed at</th><th>Retries</th><th>Failures</th><th>Resolution</th><th>Action</th></tr></thead><tbody>
            {records.map((record) => <tr key={record.task_id}><td><button className="table-link task-name" onClick={() => openRecord(record.task_id)}>{record.name}</button><span className="cell-subtext mono">{record.task_id}</span></td>
              <td><PriorityLabel priority={record.priority} /></td><td className="nowrap">{formatDate(record.failed_at)}</td><td>{record.retry_count} / {record.max_retries}</td><td>{record.failure_count}</td>
              <td>{record.resolved_at ? <span className="resolved-label">Resolved {formatDate(record.resolved_at)}</span> : <StatusPill status="failed" />}</td>
              <td>{!record.resolved_at && <button className="button button-small button-secondary" onClick={() => retry(record)} disabled={retrying}>Retry task</button>}</td>
            </tr>)}
          </tbody></table></div>
        )}
      </Panel>
      {detailLoading && <div className="modal-backdrop"><div className="dialog-card"><LoadingState label="Loading dead-letter details…" /></div></div>}
      {selected && <DeadLetterDetailDialog record={selected} onClose={() => setSelected(null)} onRetry={() => retry(selected)} retrying={retrying} />}
    </>
  );
}

function DeadLetterDetailDialog({ record, onClose, onRetry, retrying }) {
  useEscapeToClose(onClose);
  return (
    <div className="modal-backdrop" onMouseDown={(event) => event.target === event.currentTarget && onClose()}>
      <section className="dialog-card" role="dialog" aria-modal="true" aria-labelledby="dlq-detail-title">
        <div className="dialog-heading"><div><p className="eyebrow">DEAD LETTER RECORD</p><h2 id="dlq-detail-title">{record.name}</h2></div><button className="icon-button" aria-label="Close dialog" onClick={onClose}><X size={19} /></button></div>
        <dl className="detail-grid">
          <DetailItem label="Original task ID" value={record.task_id} mono /><DetailItem label="Priority" value={<PriorityLabel priority={record.priority} />} />
          <DetailItem label="First failure" value={formatDate(record.first_failed_at)} /><DetailItem label="Latest failure" value={formatDate(record.failed_at)} />
          <DetailItem label="Retry information" value={`${record.retry_count} / ${record.max_retries}`} /><DetailItem label="Failure count" value={record.failure_count} />
          <DetailItem label="Resolution" value={record.resolved_at ? `Resolved ${formatDate(record.resolved_at)}` : "Unresolved"} />
          <DetailItem label="Final error" value={record.last_error} /><DetailItem label="Description" value={record.description || "No description"} />
        </dl>
        {!record.resolved_at && <div className="form-actions"><button className="button button-secondary" onClick={onClose}>Close</button><button className="button button-primary" onClick={onRetry} disabled={retrying}>{retrying ? "Retrying…" : "Retry task"}</button></div>}
      </section>
    </div>
  );
}
