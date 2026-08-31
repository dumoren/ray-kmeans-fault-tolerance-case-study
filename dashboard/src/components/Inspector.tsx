import { useMemo, useState } from 'react'
import { BarChart3, CheckCircle2, RotateCcw } from 'lucide-react'
import type { ActiveRun, HistoryRun, RunType } from '../types'

function number(value: unknown, digits = 3) {
  return typeof value === 'number' ? value.toFixed(digits) : '—'
}

function resultMetrics(active: ActiveRun | null, history: HistoryRun[]) {
  if (active?.result) {
    const result = active.result as Record<string, any>
    const ray = result.ray ?? {}
    const sequential = result.sequential ?? {}
    const correctness = result.correctness ?? {}
    return {
      rayRuntime: ray.elapsed_seconds,
      sequentialRuntime: sequential.elapsed_seconds,
      recoveryWait: ray.failure_wait_seconds,
      finalInertia: ray.final_inertia,
      centroidError: correctness.max_absolute_centroid_error,
      locations: ray.failure_completion_locations ?? ray.task_locations,
      records: result.records ?? [],
    }
  }
  const summary = history[0]?.summary ?? {}
  return {
    rayRuntime: summary.ray_runtime,
    sequentialRuntime: summary.sequential_runtime,
    recoveryWait: summary.recovery_wait,
    finalInertia: summary.final_inertia,
    centroidError: summary.centroid_error,
    locations: summary.task_locations,
    records: summary.benchmark_records ?? [],
  }
}

interface InspectorProps {
  active: ActiveRun | null
  history: HistoryRun[]
  selected: RunType
}

export function Inspector({ active, history, selected }: InspectorProps) {
  const [tab, setTab] = useState<'live' | 'history'>('live')
  const metrics = useMemo(() => resultMetrics(active?.run_type === selected ? active : null, history), [active, history, selected])
  const running = active?.run_type === selected && !['completed', 'failed', 'aborted'].includes(active.status)
  const status = running ? active.status.replaceAll('-', ' ') : history.length ? 'completed' : 'ready'
  const locationEntries = Object.entries((metrics.locations ?? {}) as Record<string, number>)
  const completedCount = locationEntries.reduce((total, [, count]) => total + Number(count), 0)
  const benchmarkRecords = metrics.records as Array<Record<string, number>>

  return (
    <aside className="inspector">
      <div className="panel-heading"><span>RESULTS INSPECTOR</span></div>
      <div className="inspector-tabs" role="tablist">
        <button role="tab" aria-selected={tab === 'live'} onClick={() => setTab('live')}>Live</button>
        <button role="tab" aria-selected={tab === 'history'} onClick={() => setTab('history')}>History <span>{history.length}</span></button>
      </div>
      {tab === 'live' ? (
        <div className="live-results">
          <Metric label="Status" value={status.toUpperCase()} tone={running ? 'amber' : history.length ? 'green' : 'muted'} icon={running ? <RotateCcw className="spin" /> : history.length ? <CheckCircle2 /> : undefined} />
          {selected === 'benchmark' && benchmarkRecords.length > 0 ? (
            <BenchmarkChart records={benchmarkRecords} />
          ) : (
            <>
              <Metric label="Recovery wait" value={number(metrics.recoveryWait, 1) + (typeof metrics.recoveryWait === 'number' ? ' s' : '')} tone="amber" />
              <Metric label="Ray runtime" value={number(metrics.rayRuntime) + (typeof metrics.rayRuntime === 'number' ? ' s' : '')} />
              <Metric label="Sequential runtime" value={number(metrics.sequentialRuntime) + (typeof metrics.sequentialRuntime === 'number' ? ' s' : '')} />
              <Metric label="Completed tasks" value={completedCount ? completedCount.toString() : '—'} tone={completedCount ? 'green' : 'muted'} />
              <Metric label="Final inertia" value={number(metrics.finalInertia)} tone="green" />
              <Metric label="Centroid error" value={number(metrics.centroidError, 6)} tone="green" />
            </>
          )}
        </div>
      ) : (
        <div className="history-list">
          {history.length === 0 && <div className="empty-history">No saved {selected.replace('-', ' ')} runs yet.</div>}
          {history.slice(0, 12).map((item) => (
            <article className="history-row" key={item.id}>
              <div>
                <strong>{item.run_type.replace('-', ' ')}</strong>
                <time>{new Date(item.recorded_at).toLocaleString()}</time>
              </div>
              <span className={`history-status ${item.status}`}>{item.status}</span>
            </article>
          ))}
        </div>
      )}
    </aside>
  )
}

function Metric({ label, value, tone = '', icon }: { label: string; value: string; tone?: string; icon?: React.ReactNode }) {
  return (
    <div className="metric-row">
      <span>{label}</span>
      <strong className={tone}>{value}{icon}</strong>
    </div>
  )
}

function BenchmarkChart({ records }: { records: Array<Record<string, number>> }) {
  const maximum = Math.max(...records.flatMap((record) => [record.sequential_median_seconds ?? 0, record.ray_median_seconds ?? 0]), 1)
  return (
    <div className="benchmark-card">
      <div className="benchmark-title"><BarChart3 /> Runtime comparison</div>
      {records.map((record) => (
        <div className="benchmark-row" key={record.points}>
          <span>{Number(record.points).toLocaleString()}</span>
          <div className="bar-pair">
            <i className="sequential-bar" style={{ width: `${(record.sequential_median_seconds / maximum) * 100}%` }} />
            <i className="ray-bar" style={{ width: `${(record.ray_median_seconds / maximum) * 100}%` }} />
          </div>
          <strong>{record.speedup?.toFixed(2)}×</strong>
        </div>
      ))}
      <div className="chart-legend"><span><i className="legend-sequential" />Sequential</span><span><i className="legend-ray" />Ray</span></div>
    </div>
  )
}

