import { AlertCircle, Laptop, Monitor, RotateCcw, X } from 'lucide-react'
import type { ActiveRun, ClusterNode, ClusterState, RunEvent, RunType } from '../types'

function NodeCard({ node, fallbackRole }: { node?: ClusterNode; fallbackRole: 'head' | 'worker' }) {
  const role = node?.role ?? fallbackRole
  const alive = node?.alive ?? false
  const isHead = role === 'head'
  const Icon = isHead ? Laptop : Monitor
  return (
    <article className={`node-card ${alive ? 'alive' : 'unavailable'}`}>
      <span className="node-state-icon">{alive ? <span className="status-dot healthy" /> : <X />}</span>
      <Icon className="device-icon" aria-hidden="true" />
      <div className="node-copy">
        <h3>{node?.name ?? (isHead ? 'Mac head' : 'Windows worker')}</h3>
        <code>{node?.ip ?? (isHead ? '10.20.123.149' : '10.20.143.169')}</code>
        <strong>{node?.cpus ?? 0} CPUs</strong>
        {!alive && <span className="unavailable-label">Unavailable</span>}
      </div>
    </article>
  )
}

function hasEvent(events: RunEvent[], type: string) {
  return events.some((event) => event.type === type)
}

function latestEvent(events: RunEvent[], types: string[]) {
  return [...events].reverse().find((event) => types.includes(event.type))
}

interface TopologyProps {
  cluster: ClusterState
  selected: RunType
  active: ActiveRun | null
  events: RunEvent[]
}

export function Topology({ cluster, selected, active, events }: TopologyProps) {
  const head = cluster.nodes.find((node) => node.role === 'head')
  const worker = cluster.nodes.find((node) => node.role === 'worker')
  const failureRun = selected === 'recovery' || selected === 'retries-disabled'
  const failureReady = hasEvent(events, 'failure_phase_ready')
  const workerFailureEvent = latestEvent(events, ['worker_lost', 'expected_failure'])
  const workerFailureTime = Date.parse(workerFailureEvent?.timestamp ?? '')
  const clusterCheckTime = Date.parse(cluster.checked_at ?? '')
  const clusterSnapshotIsStale = Boolean(
    workerFailureEvent
      && (!Number.isFinite(clusterCheckTime)
        || !Number.isFinite(workerFailureTime)
        || clusterCheckTime <= workerFailureTime),
  )
  const workerUnavailable = !worker?.alive || clusterSnapshotIsStale
  const displayedWorker = worker && workerUnavailable
    ? { ...worker, alive: false, cpus: 0 }
    : worker
  const workerLost = Boolean(workerFailureEvent) || (failureReady && workerUnavailable)
  const retrying = hasEvent(events, 'tasks_retrying') || hasEvent(events, 'task_retrying')
  const taskCount = Number(active?.settings?.shards ?? 8)
  const runCompleted = active?.status === 'completed' || hasEvent(events, 'run_completed')
  const completedTitle = selected === 'retries-disabled' ? 'Expected failure confirmed' : 'Recovery completed on Mac'
  const completedMessage = selected === 'retries-disabled'
    ? 'The Windows task failed as expected because automatic retries were disabled.'
    : 'All retryable tasks finished successfully on the surviving node.'

  return (
    <section className="topology-panel">
      <div className="panel-heading">
        <span>CLUSTER TOPOLOGY</span>
        <span className={`live-indicator ${active ? 'active' : ''}`}>{active ? 'LIVE' : 'IDLE'}</span>
      </div>
      <div className="topology-stage">
        <NodeCard node={head} fallbackRole="head" />
        <div className={`node-link ${workerUnavailable ? 'broken' : ''}`} aria-label={workerUnavailable ? 'Connection lost' : 'Nodes connected'}>
          <span />
          {workerUnavailable ? <X /> : <span className="link-pulse" />}
          <span />
        </div>
        <NodeCard node={displayedWorker} fallbackRole="worker" />
        {failureRun && retrying && !runCompleted && (
          <div className="retry-flow" aria-label={`${taskCount} tasks retrying on the Mac`}>
            <svg viewBox="0 0 170 54" aria-hidden="true">
              <path d="M154 42 C111 43 57 39 20 8" />
              <path d="M20 8 L25 20 M20 8 L34 10" />
            </svg>
            <div className="retry-pill"><RotateCcw /><strong>{taskCount} tasks</strong></div>
          </div>
        )}
      </div>
      {failureRun ? (
        <div className={`operator-banner ${runCompleted ? 'calm' : failureReady ? 'alert' : ''}`}>
          <AlertCircle />
          <div>
            <h3>{runCompleted ? completedTitle : failureReady ? 'Worker stop required on Windows' : 'Recovery demonstration armed'}</h3>
            {!runCompleted && <code>.\scripts\kill_worker.ps1</code>}
            <p>
              {runCompleted
                ? completedMessage
                : workerLost
                ? `Failure detected automatically · ${retrying ? `retrying ${taskCount} tasks` : 'waiting for retries'}`
                : failureReady
                  ? 'Run the command on Windows; the dashboard will continue automatically.'
                  : 'The command will become active when the failure phase is ready.'}
            </p>
          </div>
        </div>
      ) : (
        <div className="operator-banner calm">
          <CheckClusterIcon />
          <div>
            <h3>{selected === 'benchmark' ? 'Benchmark compares communication and computation' : 'Healthy two-node distribution'}</h3>
            <p>{selected === 'benchmark' ? 'One warm-up and five measurements per dataset size.' : 'Tasks must complete on both laptops before the run can pass.'}</p>
          </div>
        </div>
      )}
    </section>
  )
}

function CheckClusterIcon() {
  return <span className="check-cluster">✓</span>
}
