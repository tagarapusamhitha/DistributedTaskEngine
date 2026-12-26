import {
  Activity,
  AlertCircle,
  CheckCircle2,
  Clock3,
  RefreshCw,
  Server,
  XCircle,
} from "lucide-react";

export function PageHeading({ eyebrow, title, description, actions }) {
  return (
    <div className="page-heading">
      <div>
        {eyebrow && <p className="eyebrow">{eyebrow}</p>}
        <h1>{title}</h1>
        {description && <p className="page-description">{description}</p>}
      </div>
      {actions && <div className="heading-actions">{actions}</div>}
    </div>
  );
}

export function MetricCard({ label, value, note, tone = "blue", icon: Icon }) {
  return (
    <article className={`metric-card tone-${tone}`}>
      <div className="metric-top">
        <span className="metric-label">{label}</span>
        {Icon && <span className="metric-icon"><Icon size={18} aria-hidden="true" /></span>}
      </div>
      <strong className="metric-value">{value ?? "—"}</strong>
      {note && <span className="metric-note">{note}</span>}
    </article>
  );
}

export function StatusPill({ status }) {
  const label = status?.replaceAll("_", " ") ?? "unknown";
  return <span className={`status-pill status-${status ?? "unknown"}`}>{label}</span>;
}

export function Alert({ children, tone = "error", onDismiss }) {
  const Icon = tone === "success" ? CheckCircle2 : AlertCircle;
  return (
    <div className={`alert alert-${tone}`} role={tone === "error" ? "alert" : "status"}>
      <Icon size={17} aria-hidden="true" />
      <span>{children}</span>
      {onDismiss && (
        <button className="alert-dismiss" type="button" aria-label="Dismiss message" onClick={onDismiss}>
          ×
        </button>
      )}
    </div>
  );
}

export function LoadingState({ label = "Loading data…" }) {
  return (
    <div className="state-box" role="status">
      <RefreshCw size={19} className="spin" aria-hidden="true" />
      <span>{label}</span>
    </div>
  );
}

export function EmptyState({ title, children }) {
  return (
    <div className="state-box empty-state">
      <Activity size={21} aria-hidden="true" />
      <div><strong>{title}</strong>{children && <p>{children}</p>}</div>
    </div>
  );
}

export function BackendNotice({ error }) {
  if (!error) return null;
  return (
    <Alert>
      {error.message || "Backend data could not be loaded."} Check the API URL and backend availability.
    </Alert>
  );
}

export function formatDate(value) {
  if (!value) return "—";
  const date = new Date(value);
  if (Number.isNaN(date.getTime())) return "—";
  return new Intl.DateTimeFormat(undefined, {
    dateStyle: "medium",
    timeStyle: "short",
  }).format(date);
}

export function formatPercent(value) {
  if (value == null || !Number.isFinite(Number(value))) return "—";
  return `${(Number(value) * 100).toFixed(1)}%`;
}

export function Panel({ title, subtitle, action, children, className = "" }) {
  return (
    <section className={`panel ${className}`}>
      <div className="panel-heading">
        <div><h2>{title}</h2>{subtitle && <p>{subtitle}</p>}</div>
        {action}
      </div>
      {children}
    </section>
  );
}

export function OutcomeBars({ values, label }) {
  const max = Math.max(...values.map((item) => item.value), 1);
  return (
    <div className="bars-chart" role="img" aria-label={label}>
      {values.map((item) => (
        <div className="bar-row" key={item.label}>
          <span className="bar-label">{item.label}</span>
          <div className="bar-track">
            <span className={`bar-fill bar-${item.tone}`} style={{ width: `${(item.value / max) * 100}%` }} />
          </div>
          <strong className="bar-value">{item.value}</strong>
        </div>
      ))}
    </div>
  );
}

export function WorkerStateIcon({ status }) {
  if (status === "active") return <Activity size={16} aria-hidden="true" />;
  if (status === "idle") return <Clock3 size={16} aria-hidden="true" />;
  if (status === "offline") return <XCircle size={16} aria-hidden="true" />;
  return <Server size={16} aria-hidden="true" />;
}
