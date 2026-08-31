import { Network } from 'lucide-react'
import type { ClusterState } from '../types'

export function Header({ cluster }: { cluster: ClusterState }) {
  const state = cluster.alive_count >= 2 ? 'healthy' : cluster.alive_count === 1 ? 'warning' : 'offline'
  return (
    <header className="app-header">
      <div className="brand">
        <Network aria-hidden="true" />
        <h1>Ray K-Means Control Center</h1>
      </div>
      <div className="cluster-summary" aria-live="polite">
        <span className={`status-dot ${state}`} />
        <strong>{cluster.alive_count} of 2 nodes alive</strong>
        <span className="summary-separator">·</span>
        <span>{cluster.total_cpus} CPUs available</span>
      </div>
    </header>
  )
}

