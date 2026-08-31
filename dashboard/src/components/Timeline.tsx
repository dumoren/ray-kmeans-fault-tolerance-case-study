import { Check, Circle, RotateCcw } from 'lucide-react'
import type { ActiveRun, RunEvent, RunType } from '../types'

interface TimelineProps {
  selected: RunType
  active: ActiveRun | null
  events: RunEvent[]
}

function eventTime(events: RunEvent[], types: string[]) {
  const event = events.find((item) => types.includes(item.type))
  return event ? new Date(event.timestamp).toLocaleTimeString([], { hour: '2-digit', minute: '2-digit', second: '2-digit' }) : ''
}

export function Timeline({ selected, active, events }: TimelineProps) {
  const isFailure = selected === 'recovery' || selected === 'retries-disabled'
  const runCompleted = active?.status === 'completed' || events.some((event) => event.type === 'run_completed')
  const definitions = isFailure
    ? [
        { label: 'Tasks submitted', types: ['task_started', 'run_started'] },
        { label: 'Failure phase ready', types: ['failure_phase_ready'] },
        { label: 'Worker heartbeat lost', types: ['worker_lost'] },
        { label: selected === 'recovery' ? (runCompleted ? 'Tasks retried' : 'Tasks retrying') : 'Retries disabled', types: ['tasks_retrying', 'expected_failure'] },
        { label: selected === 'recovery' ? 'Completed on Mac' : 'Expected failure confirmed', types: ['pass', 'run_completed'] },
      ]
    : selected === 'benchmark'
      ? [
          { label: 'Benchmark started', types: ['run_started'] },
          { label: 'Dataset generated', types: ['dataset_ready'] },
          { label: 'Measurements running', types: ['benchmark_measurement'] },
          { label: 'Results verified', types: ['pass'] },
          { label: 'Benchmark saved', types: ['run_completed'] },
        ]
      : [
          { label: 'Run started', types: ['run_started'] },
          { label: 'Dataset generated', types: ['dataset_ready'] },
          { label: 'Tasks distributed', types: ['task_started'] },
          { label: 'Centroids verified', types: ['pass'] },
          { label: 'Results saved', types: ['run_completed'] },
        ]
  const reached = definitions.map((item) => item.types.some((type) => events.some((event) => event.type === type)))
  const furthestReached = reached.reduce((furthest, done, index) => done ? index : furthest, -1)
  // A successful later milestone proves that every earlier phase was reached,
  // even when Ray's deduplicated logs omit an intermediate parser event.
  const completed = reached.map((done, index) => done || index < furthestReached)
  const firstPending = completed.findIndex((done) => !done)
  const runInProgress = Boolean(active && !['completed', 'failed', 'aborted'].includes(active.status))

  return (
    <section className="timeline-panel">
      <h2>Live timeline</h2>
      <div className="timeline-track">
        {definitions.map((item, index) => {
          const done = completed[index]
          const current = runInProgress && index === firstPending
          return (
            <div className={`timeline-step ${done ? 'done' : ''} ${current ? 'current' : ''}`} key={item.label}>
              <div className="timeline-line" />
              <span className="timeline-marker">
                {done ? <Check /> : current ? <RotateCcw className="spin" /> : <Circle />}
              </span>
              <strong>{item.label}</strong>
              <time>{eventTime(events, item.types)}</time>
            </div>
          )
        })}
      </div>
    </section>
  )
}
