import { Ban, CheckCircle2, RotateCcw, Square, Play } from 'lucide-react'
import type { ActiveRun, ClusterState, RunType } from '../types'

const runs: Array<{ type: RunType; label: string; icon: typeof CheckCircle2 }> = [
  { type: 'healthy', label: 'Healthy run', icon: CheckCircle2 },
  { type: 'recovery', label: 'Recovery run', icon: RotateCcw },
  { type: 'retries-disabled', label: 'Retries disabled', icon: Ban },
]

interface SidebarProps {
  selected: RunType
  active: ActiveRun | null
  cluster: ClusterState
  onSelect: (type: RunType) => void
  onStart: () => void
  onAbort: () => void
}

export function Sidebar({ selected, active, cluster, onSelect, onStart, onAbort }: SidebarProps) {
  const isRunning = Boolean(active && !['completed', 'failed', 'aborted'].includes(active.status))
  const clusterReady = cluster.alive_count >= 2
  const selectedLabel = runs.find((item) => item.type === selected)?.label ?? selected
  return (
    <aside className="sidebar">
      <div className="section-label">RUNS</div>
      <nav className="run-nav" aria-label="Experiments">
        {runs.map(({ type, label, icon: Icon }) => (
          <button
            className={`run-option ${selected === type ? 'selected' : ''}`}
            key={type}
            onClick={() => onSelect(type)}
            aria-pressed={selected === type}
          >
            <Icon aria-hidden="true" />
            <span>{label}</span>
          </button>
        ))}
      </nav>
      <div className="sidebar-divider" />
      <div className="section-label">CONTROLS</div>
      <div className="sidebar-controls">
        <button className="primary-control" onClick={onStart} disabled={isRunning || !clusterReady}>
          {isRunning ? <RotateCcw className="spin" /> : <Play />}
          <span>{isRunning ? `${active?.run_type.replace('-', ' ')} in progress` : `Start ${selectedLabel.toLowerCase()}`}</span>
        </button>
        <button className="secondary-control danger-control" onClick={onAbort} disabled={!isRunning}>
          <Square />
          <span>Abort run</span>
        </button>
      </div>
      <div className={`readiness-card ${clusterReady ? 'ready' : ''}`}>
        <span className="status-dot" />
        <div>
          <strong>{clusterReady ? 'Cluster ready' : 'Cluster unavailable'}</strong>
          <p>{cluster.message}</p>
        </div>
      </div>
    </aside>
  )
}
