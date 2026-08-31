export type RunType = 'healthy' | 'recovery' | 'retries-disabled' | 'benchmark'

export interface ClusterNode {
  ip: string
  name: string
  role: 'head' | 'worker'
  alive: boolean
  cpus: number
}

export interface ClusterState {
  connected: boolean
  checked_at: string
  alive_count: number
  total_cpus: number
  required_nodes: number
  nodes: ClusterNode[]
  message: string
}

export interface RunEvent {
  sequence: number
  type: string
  timestamp: string
  message: string
  data: Record<string, unknown>
}

export interface ActiveRun {
  id: string
  run_type: RunType
  status: string
  started_at: string
  finished_at?: string
  settings: Record<string, number | number[]>
  result?: Record<string, unknown>
  log_count: number
  logs: string[]
  exit_code?: number
  events: RunEvent[]
}

export interface HistoryRun {
  id: string
  run_type: RunType | 'verification' | 'unknown'
  status: string
  recorded_at: string
  finished_at?: string
  summary: Record<string, unknown>
  source: string
}

export type Presets = Record<RunType, Record<string, number | number[]>>

